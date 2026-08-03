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

#include "exec/iceberg/iceberg_delete_builder.h"

#include <gtest/gtest.h>
#include <roaring/roaring64.h>
#include <zlib.h>

#include <cstring>

#include "connector/deletion_vector/deletion_bitmap.h"
#include "gutil/endian.h"
#include "testutil/assert.h"

namespace starrocks {

// Builds an Iceberg deletion-vector-v1 blob for the given row positions:
//   [4-byte big-endian length][4-byte magic][roaring64 portable bitmap][4-byte big-endian CRC].
static std::vector<uint8_t> make_dv_blob(const std::vector<uint64_t>& positions) {
    roaring64_bitmap_t* bm = roaring64_bitmap_create();
    for (uint64_t p : positions) {
        roaring64_bitmap_add(bm, p);
    }
    size_t bitmap_size = roaring64_bitmap_portable_size_in_bytes(bm);
    std::vector<char> serialized(bitmap_size);
    roaring64_bitmap_portable_serialize(bm, serialized.data());
    roaring64_bitmap_free(bm);

    const uint32_t length = static_cast<uint32_t>(4 + bitmap_size); // magic + bitmap
    const uint32_t magic = 1681511377;                              // bytes {0xD1,0xD3,0x39,0x64}

    std::vector<uint8_t> blob(4 + 4 + bitmap_size + 4);
    const uint32_t length_be = LittleEndian::IsLittleEndian() ? BigEndian::FromHost32(length) : length;
    memcpy(blob.data(), &length_be, 4);
    const uint32_t magic_le = LittleEndian::IsLittleEndian() ? magic : LittleEndian::FromHost32(magic);
    memcpy(blob.data() + 4, &magic_le, 4);
    memcpy(blob.data() + 8, serialized.data(), bitmap_size);
    // Big-endian CRC-32 (zlib polynomial) over the magic bytes and the serialized bitmap.
    const uint32_t crc = static_cast<uint32_t>(crc32(0L, blob.data() + 4, static_cast<uInt>(4 + bitmap_size)));
    const uint32_t crc_be = LittleEndian::IsLittleEndian() ? BigEndian::FromHost32(crc) : crc;
    memcpy(blob.data() + 8 + bitmap_size, &crc_be, 4);
    return blob;
}

TEST(IcebergDeletionVectorBlobTest, ParseValid) {
    std::vector<uint64_t> positions = {0, 3, 7, 100, 1000000};
    std::vector<uint8_t> blob = make_dv_blob(positions);
    DeletionBitmap bitmap(roaring64_bitmap_create());
    ASSERT_OK(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap));
    ASSERT_EQ(positions.size(), bitmap.get_cardinality());
    std::vector<uint64_t> arr(bitmap.get_cardinality());
    bitmap.to_array(arr);
    EXPECT_EQ(positions, arr);
}

TEST(IcebergDeletionVectorBlobTest, ParseEmpty) {
    std::vector<uint8_t> blob = make_dv_blob({});
    DeletionBitmap bitmap(roaring64_bitmap_create());
    ASSERT_OK(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap));
    EXPECT_EQ(0u, bitmap.get_cardinality());
}

TEST(IcebergDeletionVectorBlobTest, ParseBadMagic) {
    std::vector<uint8_t> blob = make_dv_blob({1, 2, 3});
    blob[4] ^= 0xFF;
    DeletionBitmap bitmap(roaring64_bitmap_create());
    EXPECT_FALSE(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap)
                    .ok());
}

TEST(IcebergDeletionVectorBlobTest, ParseBadLength) {
    std::vector<uint8_t> blob = make_dv_blob({1, 2, 3});
    blob[0] ^= 0xFF;
    DeletionBitmap bitmap(roaring64_bitmap_create());
    EXPECT_FALSE(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap)
                    .ok());
}

TEST(IcebergDeletionVectorBlobTest, ParseBadCrc) {
    std::vector<uint8_t> blob = make_dv_blob({1, 2, 3});
    blob[blob.size() - 1] ^= 0xFF;
    DeletionBitmap bitmap(roaring64_bitmap_create());
    EXPECT_FALSE(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap)
                    .ok());
}

TEST(IcebergDeletionVectorBlobTest, ParseTooSmall) {
    std::vector<uint8_t> blob(8, 0);
    DeletionBitmap bitmap(roaring64_bitmap_create());
    EXPECT_FALSE(
            IcebergDeleteBuilder::parse_deletion_vector_blob(blob.data(), static_cast<int64_t>(blob.size()), &bitmap)
                    .ok());
}

TEST(IcebergDeletionVectorBlobTest, MergeAccumulatesAcrossBlobs) {
    DeletionBitmap bitmap(roaring64_bitmap_create());
    std::vector<uint8_t> b1 = make_dv_blob({1, 2});
    std::vector<uint8_t> b2 = make_dv_blob({2, 3, 4});
    ASSERT_OK(IcebergDeleteBuilder::parse_deletion_vector_blob(b1.data(), static_cast<int64_t>(b1.size()), &bitmap));
    ASSERT_OK(IcebergDeleteBuilder::parse_deletion_vector_blob(b2.data(), static_cast<int64_t>(b2.size()), &bitmap));
    EXPECT_EQ(4u, bitmap.get_cardinality()); // {1, 2, 3, 4}
}

} // namespace starrocks
