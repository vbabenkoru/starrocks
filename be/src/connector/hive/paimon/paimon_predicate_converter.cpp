// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "connector/hive/paimon/paimon_predicate_converter.h"

#include <paimon/data/decimal.h>
#include <paimon/predicate/literal.h>

#include "column/column.h"
#include "column/runtime_type_traits.h"
#include "common/object_pool.h"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/in_const_predicate.hpp"
#include "exprs/literal.h"
#include "gutil/casts.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_filter.h"
#include "types/date_value.h"
#include "types/datum.h"

namespace starrocks {

namespace {

template <LogicalType LT>
::paimon::Literal runtime_filter_value_to_literal(const RunTimeCppType<LT>& value) {
    if constexpr (LT == TYPE_VARCHAR || LT == TYPE_CHAR) {
        // Literal copies the bytes, so the source buffer may be released afterwards.
        return ::paimon::Literal(::paimon::FieldType::STRING, value.data, value.size);
    } else if constexpr (LT == TYPE_DATE) {
        return ::paimon::Literal(::paimon::FieldType::DATE, value.to_days_since_unix_epoch());
    } else {
        return ::paimon::Literal(value);
    }
}

std::shared_ptr<::paimon::Predicate> and_all(const std::vector<std::shared_ptr<::paimon::Predicate>>& predicates) {
    if (predicates.empty()) {
        return nullptr;
    }
    if (predicates.size() == 1) {
        return predicates[0];
    }
    auto ret = ::paimon::PredicateBuilder::And(predicates);
    return ret.ok() ? ret.value() : nullptr;
}

#define APPLY_FOR_RUNTIME_FILTER_PUSHDOWN_TYPES(M) \
    M(TYPE_TINYINT)                                \
    M(TYPE_SMALLINT)                               \
    M(TYPE_INT)                                    \
    M(TYPE_BIGINT)                                 \
    M(TYPE_VARCHAR)                                \
    M(TYPE_CHAR)                                   \
    M(TYPE_DATE)

} // namespace

PaimonPredicateConverter::PaimonPredicateConverter(const std::vector<SlotDescriptor*>& slots) : _slots(slots) {}

int PaimonPredicateConverter::_slot_index(SlotId slot_id) const {
    for (size_t i = 0; i < _slots.size(); ++i) {
        if (_slots[i]->id() == slot_id) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

bool PaimonPredicateConverter::_ok_to_push_runtime_filter(int slot_index, LogicalType filter_type,
                                                          const ColumnIdToGlobalDictMap* global_dictmaps) const {
    if (slot_index < 0) {
        return false;
    }
    const SlotDescriptor* slot = _slots[slot_index];
    // A filter over a different type (e.g. global-dict codes for a VARCHAR slot) does not
    // describe the column's stored values and must never prune by them.
    if (slot->type().type != filter_type) {
        return false;
    }
    if (global_dictmaps != nullptr && global_dictmaps->contains(slot->id())) {
        return false;
    }
    return true;
}

template <LogicalType LT>
std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::_convert_rf_min_max(int slot_index,
                                                                                 const RuntimeFilter* min_max) {
    const auto* filter = down_cast<const MinMaxRuntimeFilter<LT>*>(min_max);
    if (!filter->left_close_interval() || !filter->right_close_interval() || filter->is_empty_range() ||
        filter->is_full_range()) {
        return nullptr;
    }
    ObjectPool pool;
    const SlotDescriptor* slot = _slots[slot_index];
    const std::string field_name(slot->col_name());
    const ::paimon::FieldType field_type = translate_to_paimon_type(slot->type());
    std::vector<std::shared_ptr<::paimon::Predicate>> bounds{
            convert_ge(slot_index, field_name, field_type,
                       runtime_filter_value_to_literal<LT>(filter->min_value(&pool)), false),
            convert_le(slot_index, field_name, field_type,
                       runtime_filter_value_to_literal<LT>(filter->max_value(&pool)), false)};
    return and_all(bounds);
}

template <LogicalType LT>
std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::_convert_rf_in(int slot_index, const Expr* in_pred,
                                                                            size_t max_in_values) {
    const auto* pred = down_cast<const VectorizedInConstPredicate<LT>*>(in_pred);
    if (!pred->is_join_runtime_filter() || pred->is_not_in() || pred->null_in_set()) {
        return nullptr;
    }
    const auto& hash_set = pred->hash_set();
    if (hash_set.empty() || hash_set.size() > max_in_values) {
        return nullptr;
    }
    std::vector<::paimon::Literal> literals;
    literals.reserve(hash_set.size());
    for (const auto& value : hash_set) {
        literals.emplace_back(runtime_filter_value_to_literal<LT>(value));
    }
    const SlotDescriptor* slot = _slots[slot_index];
    return convert_in(slot_index, std::string(slot->col_name()), translate_to_paimon_type(slot->type()), literals,
                      false);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_runtime_filters(
        const RuntimeFilterProbeCollector* collector,
        const std::unordered_map<SlotId, std::vector<ExprContext*>>& conjunct_ctxs_by_slot,
        const ColumnIdToGlobalDictMap* global_dictmaps, size_t max_in_values) {
    std::vector<std::shared_ptr<::paimon::Predicate>> predicates;

    if (collector != nullptr) {
        for (const auto& [filter_id, desc] : collector->descriptors()) {
            if (desc == nullptr || !desc->can_push_down_runtime_filter()) {
                continue;
            }
            const RuntimeFilter* filter = desc->runtime_filter(-1);
            SlotId slot_id;
            if (filter == nullptr || filter->has_null() || !desc->is_probe_slot_ref(&slot_id)) {
                continue;
            }
            const int slot_index = _slot_index(slot_id);
            const LogicalType filter_type = desc->probe_expr_type();
            const RuntimeFilter* min_max = filter->get_min_max_filter();
            if (min_max == nullptr || !_ok_to_push_runtime_filter(slot_index, filter_type, global_dictmaps)) {
                continue;
            }
            std::shared_ptr<::paimon::Predicate> predicate;
            switch (filter_type) {
#define CONVERT_RF_MIN_MAX(LT)                                    \
    case LT:                                                      \
        predicate = _convert_rf_min_max<LT>(slot_index, min_max); \
        break;
                APPLY_FOR_RUNTIME_FILTER_PUSHDOWN_TYPES(CONVERT_RF_MIN_MAX)
#undef CONVERT_RF_MIN_MAX
            default:
                break;
            }
            if (predicate != nullptr) {
                predicates.push_back(std::move(predicate));
            }
        }
    }

    // Static IN lists are already handled by convert(); only join runtime in-filters, which keep
    // their values in a hash set instead of literal children, are picked up here.
    for (const auto& [slot_id, ctxs] : conjunct_ctxs_by_slot) {
        const int slot_index = _slot_index(slot_id);
        for (ExprContext* ctx : ctxs) {
            const Expr* root = ctx->root();
            if (root->node_type() != TExprNodeType::IN_PRED || root->op() != TExprOpcode::FILTER_IN ||
                root->get_num_children() != 1 || !root->get_child(0)->is_slotref()) {
                continue;
            }
            const LogicalType filter_type = root->get_child(0)->type().type;
            if (!_ok_to_push_runtime_filter(slot_index, filter_type, global_dictmaps)) {
                continue;
            }
            std::shared_ptr<::paimon::Predicate> predicate;
            switch (filter_type) {
#define CONVERT_RF_IN(LT)                                                \
    case LT:                                                             \
        predicate = _convert_rf_in<LT>(slot_index, root, max_in_values); \
        break;
                APPLY_FOR_RUNTIME_FILTER_PUSHDOWN_TYPES(CONVERT_RF_IN)
#undef CONVERT_RF_IN
            default:
                break;
            }
            if (predicate != nullptr) {
                predicates.push_back(std::move(predicate));
            }
        }
    }

    return and_all(predicates);
}
std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert(const std::vector<Expr*>* conjuncts) {
    return convert_compound(TExprOpcode::type::COMPOUND_AND, conjuncts, false);
}

std::shared_ptr<::paimon::Predicate> PaimonPredicateConverter::convert(starrocks::Expr* conjunct, bool neg) {
    const TExprNodeType::type& node_type = conjunct->node_type();
    if (node_type == TExprNodeType::type::RUNTIME_FILTER_MIN_MAX_EXPR) {
        return nullptr;
    }

    const TExprOpcode::type& op_type = conjunct->op();

    if (node_type == TExprNodeType::type::COMPOUND_PRED) {
        if (op_type == TExprOpcode::COMPOUND_AND || op_type == TExprOpcode::COMPOUND_OR) {
            return convert_compound(op_type, &conjunct->children(), neg);
        }
        if (op_type == TExprOpcode::COMPOUND_NOT) {
            DCHECK(conjunct->children().size() == 1);
            return convert(conjunct->get_child(0), !neg);
        }
    }

    // slot ref, like SELECT * FROM tbl where col;
    if (node_type == TExprNodeType::type::SLOT_REF) {
        auto* ref = down_cast<const ColumnRef*>(conjunct);
        DCHECK(conjunct->type().type == LogicalType::TYPE_BOOLEAN);
        for (size_t i = 0; i < _slots.size(); ++i) {
            SlotDescriptor* slot = _slots[i];
            if (slot->id() == ref->slot_id()) {
                if (!_ok_to_paimon_type(slot->type())) {
                    break;
                }
                return convert_equal(i, std::string(slot->col_name()), translate_to_paimon_type(slot->type()),
                                     ::paimon::Literal(true), neg);
            }
        }
    }

    // literal processing
    if (node_type == TExprNodeType::BOOL_LITERAL || node_type == TExprNodeType::NULL_LITERAL) {
        return nullptr;
    }

    if (conjunct->get_num_children() == 0) {
        return nullptr;
    }
    Expr* left = conjunct->get_child(0);
    if (!left->is_slotref()) {
        return nullptr;
    }
    auto* ref = down_cast<const ColumnRef*>(left);
    for (size_t i = 0; i < _slots.size(); ++i) {
        SlotDescriptor* slot = _slots[i];
        if (slot->id() == ref->slot_id()) {
            if (!_ok_to_paimon_type(slot->type())) {
                break;
            }
            ::paimon::FieldType fieldType = translate_to_paimon_type(slot->type());
            auto fieldName = std::string(slot->col_name());
            if (node_type == TExprNodeType::IS_NULL_PRED || node_type == TExprNodeType::FUNCTION_CALL) {
                std::string null_function_name;
                if (conjunct->is_null_scalar_function(null_function_name)) {
                    if (null_function_name == "null") {
                        return convert_null(i, fieldName, fieldType, neg);
                    }
                    if (null_function_name == "not null") {
                        return convert_null(i, fieldName, fieldType, !neg);
                    }
                }
            }
            if (node_type == TExprNodeType::type::BINARY_PRED) {
                Expr* lit = conjunct->get_child(1);
                // `col <=> NULL` matches exactly the rows where col IS NULL, but paimon leaf
                // functions are null-false, so Equal(null) would filter those rows out.
                if (op_type == TExprOpcode::EQ_FOR_NULL && lit->node_type() == TExprNodeType::NULL_LITERAL) {
                    return convert_null(i, fieldName, fieldType, neg);
                }
                if (_ok_to_paimon_literal(lit)) {
                    ::paimon::Literal&& literal = translate_to_paimon_literal(lit);
                    switch (op_type) {
                    case TExprOpcode::EQ:
                    case TExprOpcode::EQ_FOR_NULL:
                        return convert_equal(i, fieldName, fieldType, literal, neg);
                    case TExprOpcode::NE:
                        return convert_equal(i, fieldName, fieldType, literal, !neg);
                    case TExprOpcode::LE:
                        return convert_le(i, fieldName, fieldType, literal, neg);
                    case TExprOpcode::LT:
                        return convert_lt(i, fieldName, fieldType, literal, neg);
                    case TExprOpcode::GE:
                        return convert_ge(i, fieldName, fieldType, literal, neg);
                    case TExprOpcode::GT:
                        return convert_gt(i, fieldName, fieldType, literal, neg);
                    default:
                        break;
                    }
                }
            }
            if (node_type == TExprNodeType::IN_PRED && conjunct->get_num_children() > 1) {
                for (int child = 1; child < conjunct->get_num_children(); ++child) {
                    if (!_ok_to_paimon_literal(conjunct->get_child(child))) {
                        return nullptr;
                    }
                }
                std::vector<::paimon::Literal> literals;
                translate_to_paimon_in_list_literals(conjunct, literals);
                return convert_in(i, fieldName, fieldType, literals, (op_type == TExprOpcode::FILTER_NOT_IN) ^ neg);
            }
        }
    }

    return nullptr;
}

std::shared_ptr<::paimon::Predicate> PaimonPredicateConverter::convert_compound(TExprOpcode::type op_type,
                                                                                const std::vector<Expr*>* children,
                                                                                bool neg) {
    std::vector<std::shared_ptr<::paimon::Predicate>> predicates;
    predicates.reserve(children->size());
    for (const auto& item : *children) {
        auto predicate = convert(item, neg);
        if (neg ^ (op_type == TExprOpcode::type::COMPOUND_AND)) {
            if (predicate != nullptr) {
                predicates.push_back(predicate);
            }
        } else {
            if (predicate == nullptr) {
                return nullptr;
            }
            predicates.push_back(predicate);
        }
    }

    if (predicates.size() == 0) {
        return nullptr;
    }

    if (neg ^ (op_type == TExprOpcode::type::COMPOUND_AND)) {
        const ::paimon::Result<std::shared_ptr<::paimon::Predicate>> ret = ::paimon::PredicateBuilder::And(predicates);
        return ret.value();
    }
    const ::paimon::Result<std::shared_ptr<::paimon::Predicate>> ret = ::paimon::PredicateBuilder::Or(predicates);
    return ret.value();
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_null(int32_t field_index,
                                                                          const std::string& field_name,
                                                                          const paimon::FieldType& fieldType,
                                                                          bool neg) {
    return neg ? ::paimon::PredicateBuilder::IsNotNull(field_index, field_name, fieldType)
               : ::paimon::PredicateBuilder::IsNull(field_index, field_name, fieldType);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_equal(int32_t field_index,
                                                                           const std::string& field_name,
                                                                           const paimon::FieldType& fieldType,
                                                                           const paimon::Literal& literal, bool neg) {
    return neg ? ::paimon::PredicateBuilder::NotEqual(field_index, field_name, fieldType, literal)
               : ::paimon::PredicateBuilder::Equal(field_index, field_name, fieldType, literal);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_le(int32_t field_index,
                                                                        const std::string& field_name,
                                                                        const paimon::FieldType& fieldType,
                                                                        const paimon::Literal& literal, bool neg) {
    return neg ? ::paimon::PredicateBuilder::GreaterThan(field_index, field_name, fieldType, literal)
               : ::paimon::PredicateBuilder::LessOrEqual(field_index, field_name, fieldType, literal);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_lt(int32_t field_index,
                                                                        const std::string& field_name,
                                                                        const paimon::FieldType& fieldType,
                                                                        const paimon::Literal& literal, bool neg) {
    return neg ? ::paimon::PredicateBuilder::GreaterOrEqual(field_index, field_name, fieldType, literal)
               : ::paimon::PredicateBuilder::LessThan(field_index, field_name, fieldType, literal);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_ge(int32_t field_index,
                                                                        const std::string& field_name,
                                                                        const paimon::FieldType& fieldType,
                                                                        const paimon::Literal& literal, bool neg) {
    return neg ? ::paimon::PredicateBuilder::LessThan(field_index, field_name, fieldType, literal)
               : ::paimon::PredicateBuilder::GreaterOrEqual(field_index, field_name, fieldType, literal);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_gt(int32_t field_index,
                                                                        const std::string& field_name,
                                                                        const paimon::FieldType& fieldType,
                                                                        const paimon::Literal& literal, bool neg) {
    return neg ? ::paimon::PredicateBuilder::LessOrEqual(field_index, field_name, fieldType, literal)
               : ::paimon::PredicateBuilder::GreaterThan(field_index, field_name, fieldType, literal);
}

std::shared_ptr<paimon::Predicate> PaimonPredicateConverter::convert_in(int32_t field_index,
                                                                        const std::string& field_name,
                                                                        const ::paimon::FieldType& fieldType,
                                                                        const std::vector<::paimon::Literal>& literals,
                                                                        bool neg) {
    return neg ? ::paimon::PredicateBuilder::NotIn(field_index, field_name, fieldType, literals)
               : ::paimon::PredicateBuilder::In(field_index, field_name, fieldType, literals);
}

// FIXME: paimon-cpp page-index pruning misreads 4/8-byte FIXED_LEN_BYTE_ARRAY decimal stats
// (apache/paimon-cpp#345). Precision 7-9 and 17-18 encode to exactly those widths, so keep them
// out of pushdown until the fix lands.
bool PaimonPredicateConverter::_ok_to_paimon_decimal(const starrocks::TypeDescriptor& type) {
    return !((type.precision >= 7 && type.precision <= 9) || (type.precision >= 17 && type.precision <= 18));
}

bool PaimonPredicateConverter::_ok_to_paimon_literal(starrocks::Expr* lit) {
    // translate_to_paimon_literal down_casts to VectorizedLiteral, so anything that is
    // not a literal (e.g. a function call on the right-hand side) must be rejected here.
    if (!lit->is_literal()) {
        return false;
    }
    // paimon-cpp's PredicateValidator rejects predicates carrying null literals, so a NULL
    // operand (e.g. `col IN (1, NULL)`) must skip pushdown instead of failing reader creation.
    // The only supported null comparison, `col <=> NULL`, is rewritten to IS NULL before
    // this check runs.
    if (lit->node_type() == TExprNodeType::type::NULL_LITERAL) {
        return false;
    }
    LogicalType ltype = lit->type().type;
    switch (ltype) {
    case LogicalType::TYPE_BOOLEAN:
    case LogicalType::TYPE_TINYINT:
    case LogicalType::TYPE_SMALLINT:
    case LogicalType::TYPE_INT:
    case LogicalType::TYPE_BIGINT:
    case LogicalType::TYPE_FLOAT:
    case LogicalType::TYPE_DOUBLE:
    case LogicalType::TYPE_VARCHAR:
    case LogicalType::TYPE_CHAR:
    case LogicalType::TYPE_DATE:
        return true;
    case LogicalType::TYPE_DECIMAL32:
    case LogicalType::TYPE_DECIMAL64:
    case LogicalType::TYPE_DECIMAL128:
        return _ok_to_paimon_decimal(lit->type());
    default:
        return false;
    }
}

// Literal support BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, STRING, BINARY,
// TIMESTAMP, DECIMAL, DATE
paimon::Literal PaimonPredicateConverter::translate_to_paimon_literal(starrocks::Expr* lit) {
    TExprNodeType::type node_type = lit->node_type();
    if (node_type == TExprNodeType::type::NULL_LITERAL) {
        return ::paimon::Literal(paimon::FieldType::BOOLEAN);
    }

    auto* vlit = down_cast<VectorizedLiteral*>(lit);
    const auto ptr = vlit->evaluate_checked(nullptr, nullptr).value();
    if (ptr->only_null()) {
        return ::paimon::Literal(paimon::FieldType::BOOLEAN);
    }

    paimon::FieldType paimon_data_type = translate_to_paimon_type(lit->type());
    const Datum& datum = ptr->get(0);

    switch (paimon_data_type) {
    case ::paimon::FieldType::BOOLEAN:
        return ::paimon::Literal(datum.get_int8() != 0);
    case ::paimon::FieldType::TINYINT:
        return ::paimon::Literal(datum.get_int8());
    case ::paimon::FieldType::SMALLINT:
        return ::paimon::Literal(datum.get_int16());
    case ::paimon::FieldType::INT:
        return ::paimon::Literal(datum.get_int32());
    case ::paimon::FieldType::BIGINT:
        return ::paimon::Literal(datum.get_int64());
    case ::paimon::FieldType::FLOAT:
        return ::paimon::Literal(datum.get_float());
    case ::paimon::FieldType::DOUBLE:
        return ::paimon::Literal(datum.get_double());
    case ::paimon::FieldType::STRING: {
        const Slice& slice = datum.get_slice();
        return ::paimon::Literal(::paimon::FieldType::STRING, slice.data, slice.size);
    }
    case ::paimon::FieldType::DATE:
        return ::paimon::Literal(::paimon::FieldType::DATE, datum.get_date().to_days_since_unix_epoch());
    case ::paimon::FieldType::DECIMAL: {
        const TypeDescriptor& type = lit->type();
        __int128_t unscaled;
        switch (type.type) {
        case LogicalType::TYPE_DECIMAL32:
            unscaled = datum.get_int32();
            break;
        case LogicalType::TYPE_DECIMAL64:
            unscaled = datum.get_int64();
            break;
        default:
            unscaled = datum.get_int128();
            break;
        }
        return ::paimon::Literal(::paimon::Decimal(type.precision, type.scale, unscaled));
    }
    default:
        throw std::runtime_error("unknown data type error");
    }
}

bool PaimonPredicateConverter::_ok_to_paimon_type(const starrocks::TypeDescriptor& type) {
    LogicalType ltype = type.type;
    switch (ltype) {
    case LogicalType::TYPE_BOOLEAN:
    case LogicalType::TYPE_TINYINT:
    case LogicalType::TYPE_SMALLINT:
    case LogicalType::TYPE_INT:
    case LogicalType::TYPE_BIGINT:
    case LogicalType::TYPE_FLOAT:
    case LogicalType::TYPE_DOUBLE:
    case LogicalType::TYPE_CHAR:
    case LogicalType::TYPE_VARCHAR:
    case LogicalType::TYPE_DATE:
        return true;
    case LogicalType::TYPE_DECIMAL32:
    case LogicalType::TYPE_DECIMAL64:
    case LogicalType::TYPE_DECIMAL128:
        return _ok_to_paimon_decimal(type);
    default:
        return false;
    }
}

::paimon::FieldType PaimonPredicateConverter::translate_to_paimon_type(const starrocks::TypeDescriptor& type) {
    LogicalType ltype = type.type;
    switch (ltype) {
    case LogicalType::TYPE_BOOLEAN:
        return ::paimon::FieldType::BOOLEAN;
    case LogicalType::TYPE_TINYINT:
        return ::paimon::FieldType::TINYINT;
    case LogicalType::TYPE_SMALLINT:
        return ::paimon::FieldType::SMALLINT;
    case LogicalType::TYPE_INT:
        return ::paimon::FieldType::INT;
    case LogicalType::TYPE_BIGINT:
        return ::paimon::FieldType::BIGINT;
    case LogicalType::TYPE_FLOAT:
        return ::paimon::FieldType::FLOAT;
    case LogicalType::TYPE_DOUBLE:
        return ::paimon::FieldType::DOUBLE;
    case LogicalType::TYPE_CHAR:
    case LogicalType::TYPE_VARCHAR:
        return ::paimon::FieldType::STRING;
    case LogicalType::TYPE_BINARY:
        return ::paimon::FieldType::BINARY;
    case LogicalType::TYPE_DATE:
        return ::paimon::FieldType::DATE;
    case LogicalType::TYPE_DECIMAL32:
    case LogicalType::TYPE_DECIMAL64:
    case LogicalType::TYPE_DECIMAL128:
        return ::paimon::FieldType::DECIMAL;
    default:
        return ::paimon::FieldType::UNKNOWN;
    }
}

void PaimonPredicateConverter::translate_to_paimon_in_list_literals(starrocks::Expr* in_list_expr,
                                                                    std::vector<::paimon::Literal>& ret) {
    for (int i = 1; i < in_list_expr->get_num_children(); i++) {
        ret.emplace_back(translate_to_paimon_literal(in_list_expr->get_child(i)));
    }
}

} // namespace starrocks
