#include <gtest/gtest.h>

#include "bloom.h"
#include "test_util.h"

using namespace lsmkv;

TEST(Bloom, ZeroBitsDisablesFilter) {
  BloomFilterBuilder builder(0);
  builder.AddKey("existing");
  auto filter = builder.Finish();
  EXPECT_TRUE(filter.empty());
  EXPECT_TRUE(BloomMayContain(filter, "existing"));
  EXPECT_TRUE(BloomMayContain(filter, "absent"));
}

TEST(Bloom, NoFalseNegatives) {
  BloomFilterBuilder b(10);
  for (int i = 0; i < 10000; ++i) b.AddKey(Key(i));
  std::string f = b.Finish();
  for (int i = 0; i < 10000; ++i) ASSERT_TRUE(BloomMayContain(f, Key(i)));
}

TEST(Bloom, FalsePositiveRateNearOnePercent) {
  BloomFilterBuilder b(10);
  for (int i = 0; i < 10000; ++i) b.AddKey(Key(i));
  std::string f = b.Finish();
  int fp = 0;
  const int probes = 100000;
  for (int i = 0; i < probes; ++i) fp += BloomMayContain(f, Key(1000000 + i));
  double rate = double(fp) / probes;
  EXPECT_LT(rate, 0.02) << "fp rate " << rate;
}
