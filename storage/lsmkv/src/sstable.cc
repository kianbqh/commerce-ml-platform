#include "sstable.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>

#include "bloom.h"
#include "coding.h"

namespace lsmkv {

static constexpr uint64_t kMagic = 0x4c534d4b56535354ull;  // "LSMKVSST"
static constexpr size_t kFooterSize = 40;

struct SSTableWriter::BloomState {
  explicit BloomState(int bits) : b(bits) {}
  BloomFilterBuilder b;
};

SSTableWriter::SSTableWriter(const std::string& path, size_t block_size, int bloom_bits_per_key)
    : block_size_(block_size), bloom_bits_(bloom_bits_per_key), bloom_(new BloomState(bloom_bits_per_key)) {
  fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
}

SSTableWriter::~SSTableWriter() {
  if (fd_ >= 0) ::close(fd_);
}

bool SSTableWriter::WriteAll(const std::string& s) {
  size_t off = 0;
  while (off < s.size()) {
    ssize_t n = ::write(fd_, s.data() + off, s.size() - off);
    if (n <= 0) return false;
    off += static_cast<size_t>(n);
  }
  return true;
}

void SSTableWriter::Add(std::string_view key, ValueType type, std::string_view value) {
  if (num_entries_ == 0) smallest_.assign(key);
  largest_.assign(key);
  if (block_.empty()) block_first_key_.assign(key);
  PutLengthPrefixed(&block_, key);
  block_.push_back(static_cast<char>(type));
  PutLengthPrefixed(&block_, value);
  bloom_->b.AddKey(key);
  ++num_entries_;
  if (block_.size() >= block_size_) FlushBlock();
}

void SSTableWriter::FlushBlock() {
  if (block_.empty()) return;
  PutLengthPrefixed(&index_entries_, block_first_key_);
  PutFixed64(&index_entries_, offset_ + buffer_.size());
  PutFixed32(&index_entries_, static_cast<uint32_t>(block_.size()));
  buffer_ += block_;
  block_.clear();
  if (buffer_.size() >= (1u << 20)) {
    if (!WriteAll(buffer_)) io_error_ = true;
    offset_ += buffer_.size();
    buffer_.clear();
  }
}

bool SSTableWriter::Finish(bool sync) {
  FlushBlock();
  std::string index;
  PutVarint32(&index, static_cast<uint32_t>(num_entries_));
  PutLengthPrefixed(&index, largest_);
  index += index_entries_;
  uint64_t index_off = offset_ + buffer_.size();
  buffer_ += index;
  std::string bloom = bloom_->b.Finish();
  uint64_t bloom_off = offset_ + buffer_.size();
  buffer_ += bloom;
  PutFixed64(&buffer_, index_off);
  PutFixed64(&buffer_, index.size());
  PutFixed64(&buffer_, bloom_off);
  PutFixed64(&buffer_, bloom.size());
  PutFixed64(&buffer_, kMagic);
  if (!WriteAll(buffer_)) io_error_ = true;
  offset_ += buffer_.size();
  buffer_.clear();
  if (sync && ::fsync(fd_) != 0) io_error_ = true;
  ::close(fd_);
  fd_ = -1;
  return !io_error_;
}

static bool PreadAll(int fd, uint64_t off, size_t n, std::string* out) {
  out->resize(n);
  size_t done = 0;
  while (done < n) {
    ssize_t r = ::pread(fd, out->data() + done, n - done, static_cast<off_t>(off + done));
    if (r <= 0) return false;
    done += static_cast<size_t>(r);
  }
  return true;
}

std::shared_ptr<SSTableReader> SSTableReader::Open(const std::string& path) {
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) return nullptr;
  struct stat st;
  if (::fstat(fd, &st) != 0 || static_cast<size_t>(st.st_size) < kFooterSize) {
    ::close(fd);
    return nullptr;
  }
  std::shared_ptr<SSTableReader> t(new SSTableReader());
  t->fd_ = fd;
  t->file_size_ = static_cast<uint64_t>(st.st_size);
  std::string footer;
  if (!PreadAll(fd, t->file_size_ - kFooterSize, kFooterSize, &footer)) return nullptr;
  uint64_t index_off = DecodeFixed64(footer.data());
  uint64_t index_size = DecodeFixed64(footer.data() + 8);
  uint64_t bloom_off = DecodeFixed64(footer.data() + 16);
  uint64_t bloom_size = DecodeFixed64(footer.data() + 24);
  if (DecodeFixed64(footer.data() + 32) != kMagic) return nullptr;
  if (index_off + index_size > t->file_size_ || bloom_off + bloom_size > t->file_size_) return nullptr;
  std::string index;
  if (!PreadAll(fd, index_off, index_size, &index)) return nullptr;
  if (!PreadAll(fd, bloom_off, bloom_size, &t->bloom_)) return nullptr;
  const char* p = index.data();
  const char* lim = p + index.size();
  uint32_t n;
  p = GetVarint32(p, lim, &n);
  if (!p) return nullptr;
  t->num_entries_ = n;
  std::string_view largest;
  p = GetLengthPrefixed(p, lim, &largest);
  if (!p) return nullptr;
  t->largest_.assign(largest);
  while (p < lim) {
    std::string_view fk;
    p = GetLengthPrefixed(p, lim, &fk);
    if (!p || lim - p < 12) return nullptr;
    BlockHandle h{std::string(fk), DecodeFixed64(p), DecodeFixed32(p + 8)};
    p += 12;
    t->blocks_.push_back(std::move(h));
  }
  if (t->blocks_.empty()) return nullptr;
  return t;
}

SSTableReader::~SSTableReader() {
  if (fd_ >= 0) ::close(fd_);
}

bool SSTableReader::ReadBlock(size_t idx, std::string* out) const {
  const BlockHandle& h = blocks_[idx];
  return PreadAll(fd_, h.offset, h.size, out);
}

size_t SSTableReader::FindBlock(std::string_view key) const {
  // upper_bound on first_key, then step back one.
  auto it = std::upper_bound(blocks_.begin(), blocks_.end(), key,
                             [](std::string_view k, const BlockHandle& b) { return k < std::string_view(b.first_key); });
  if (it == blocks_.begin()) return 0;
  return static_cast<size_t>(it - blocks_.begin()) - 1;
}

SSTableReader::GetResult SSTableReader::Get(std::string_view key, std::string* value, ReadStats* stats) const {
  if (key < std::string_view(smallest()) || key > std::string_view(largest_)) return GetResult::kNotFound;
  if (stats) ++stats->bloom_checks;
  if (!BloomMayContain(bloom_, key)) {
    if (stats) ++stats->bloom_negatives;
    return GetResult::kNotFound;
  }
  std::string block;
  if (!ReadBlock(FindBlock(key), &block)) return GetResult::kNotFound;
  if (stats) ++stats->block_reads;
  const char* p = block.data();
  const char* lim = p + block.size();
  while (p < lim) {
    std::string_view k, v;
    p = GetLengthPrefixed(p, lim, &k);
    if (!p || p >= lim) break;
    ValueType t = static_cast<ValueType>(*p++);
    p = GetLengthPrefixed(p, lim, &v);
    if (!p) break;
    if (k == key) {
      if (t == ValueType::kDeletion) return GetResult::kDeleted;
      value->assign(v);
      return GetResult::kFound;
    }
    if (k > key) break;
  }
  if (stats) ++stats->bloom_false_positives;
  return GetResult::kNotFound;
}

void SSTableReader::Iterator::LoadBlock(size_t idx) {
  block_idx_ = idx;
  valid_ = false;
  while (block_idx_ < t_->blocks_.size()) {
    if (!t_->ReadBlock(block_idx_, &block_)) return;
    pos_ = 0;
    if (ParseNext()) return;
    ++block_idx_;
  }
}

bool SSTableReader::Iterator::ParseNext() {
  const char* base = block_.data();
  const char* p = base + pos_;
  const char* lim = base + block_.size();
  if (p >= lim) return valid_ = false;
  std::string_view k, v;
  p = GetLengthPrefixed(p, lim, &k);
  if (!p || p >= lim) return valid_ = false;
  type_ = static_cast<ValueType>(*p++);
  p = GetLengthPrefixed(p, lim, &v);
  if (!p) return valid_ = false;
  key_ = k;
  value_ = v;
  pos_ = static_cast<size_t>(p - base);
  return valid_ = true;
}

void SSTableReader::Iterator::Next() {
  if (!ParseNext()) LoadBlock(block_idx_ + 1);
}

void SSTableReader::Iterator::Seek(std::string_view target) {
  LoadBlock(t_->FindBlock(target));
  while (valid_ && key_ < target) Next();
}

}  // namespace lsmkv
