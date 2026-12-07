#include "bridge.h"
#include "hnswlib/hnswlib.h"
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <exception>
#include "journal.h"
static std::unique_ptr<hnswlib::SpaceInterface<float>> make_space(int d, int metric) {
 if (metric == 0) return std::unique_ptr<hnswlib::SpaceInterface<float>>(new hnswlib::L2Space(d));
 if (metric == 1) return std::unique_ptr<hnswlib::SpaceInterface<float>>(new hnswlib::InnerProductSpace(d));
 throw std::runtime_error("unsupported metric");
}
class BitsetFilter : public hnswlib::BaseFilterFunctor {
 public:
 const uint64_t* bits;
 uint64_t word_count;
 BitsetFilter(const uint64_t* b, uint64_t words) : bits(b), word_count(words) {}
 bool operator()(hnswlib::labeltype id) override {
  uint64_t w = static_cast<uint64_t>(id) >> 6;
  if (w >= word_count) return false;
  return ((bits[w] >> (static_cast<uint64_t>(id) & 63)) & 1ULL) != 0;
 }
};
struct Index {
 std::unique_ptr<hnswlib::SpaceInterface<float>> space;
 std::unique_ptr<hnswlib::HierarchicalNSW<float>> graph;
 std::shared_timed_mutex mu;
 std::unique_ptr<journal::Capture> capture;
 bool read_only{false};
 void* mmap_base{nullptr};
 size_t mmap_len{0};
 Index(int d,int m,int ef,int metric):space(make_space(d,metric)),graph(new hnswlib::HierarchicalNSW<float>(space.get(),256,m,ef,42)){}
 explicit Index(std::unique_ptr<hnswlib::SpaceInterface<float>> s):space(std::move(s)),read_only(true){}
 void open_mmap(const char* path,uint64_t offset,uint64_t length){
  int fd = ::open(path, O_RDONLY);
  if (fd < 0) throw std::runtime_error("failed to open mmap segment file");
  struct stat st;
  if (::fstat(fd, &st) != 0) {
   ::close(fd);
   throw std::runtime_error("failed to stat mmap segment file");
  }
  uint64_t fsize = static_cast<uint64_t>(st.st_size);
  if (st.st_size <= 0 || offset > fsize || length > fsize - offset) {
   ::close(fd);
   throw std::runtime_error("mmap segment range out of bounds");
  }
  void* mapped = ::mmap(nullptr, static_cast<size_t>(fsize), PROT_READ, MAP_PRIVATE, fd, 0);
  ::close(fd);
  if (mapped == MAP_FAILED) {
   throw std::runtime_error("mmap segment file failed");
  }
  mmap_base = mapped;
  mmap_len = static_cast<size_t>(fsize);
  graph.reset(new hnswlib::HierarchicalNSW<float>(space.get()));
  graph->loadIndexMemory(static_cast<const char*>(mmap_base) + offset, static_cast<size_t>(length), space.get());
 }
 ~Index() {
  graph.reset();
  if (mmap_base != nullptr) {
   ::munmap(mmap_base, mmap_len);
   mmap_base = nullptr;
   mmap_len = 0;
  }
 }
};
static char* fail(const std::exception& e){return strdup(e.what());}
extern "C" {
char* ann_vector(void*p,uint64_t label,float*out){try{auto&x=*static_cast<Index*>(p);std::shared_lock<std::shared_timed_mutex>lock(x.mu);auto found=x.graph->label_lookup_.find(label);if(found==x.graph->label_lookup_.end())throw std::runtime_error("missing patch vector label");memcpy(out,x.graph->getDataByInternalId(found->second),x.graph->data_size_);return nullptr;}catch(const std::exception&e){return fail(e);}}
void* ann_new(int d,int m,int ef,char** error){return ann_new_metric(d,m,ef,0,error);}
void* ann_new_metric(int d,int m,int ef,int metric,char** error){try{return new Index(d,m,ef,metric);}catch(const std::exception& e){*error=fail(e);return nullptr;}}
void* ann_open_mmap(const char* path,uint64_t offset,uint64_t length,int d,int metric,char** error){try{std::unique_ptr<Index> idx(new Index(make_space(d,metric)));idx->open_mmap(path,offset,length);return idx.release();}catch(const std::exception& e){*error=fail(e);return nullptr;}}
void ann_free(void* p){delete static_cast<Index*>(p);}
char* ann_add(void* p,uint64_t id,const float* v){try{auto& x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex> lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");if(x.capture && x.graph->label_lookup_.count(id))throw std::runtime_error("journal requires new labels");if(x.graph->cur_element_count==x.graph->max_elements_){const size_t max_cap=(size_t(512u)<<20)/x.graph->size_data_per_element_;if(x.graph->max_elements_>=max_cap)throw std::runtime_error("graph capacity limit exceeded");size_t next_cap=x.graph->max_elements_?x.graph->max_elements_*2:256;if(next_cap>max_cap)next_cap=max_cap;x.graph->resizeIndex(next_cap);}x.graph->addPoint(v,id);return nullptr;}catch(const std::exception& e){return fail(e);}}
char* ann_search(void* p,const float* v,int k,int ef,uint64_t* ids,int* count,uint64_t* computations){return ann_search_filtered_dists(p,v,k,ef,nullptr,0,ids,nullptr,count,computations);}
char* ann_search_filtered(void* p,const float* v,int k,int ef,const uint64_t* allow_bits,uint64_t word_count,uint64_t* ids,int* count,uint64_t* computations){return ann_search_filtered_dists(p,v,k,ef,allow_bits,word_count,ids,nullptr,count,computations);}
char* ann_search_filtered_dists(void* p,const float* v,int k,int ef,const uint64_t* allow_bits,uint64_t word_count,uint64_t* ids,float* dists,int* count,uint64_t* computations){try{auto& x=*static_cast<Index*>(p);std::shared_lock<std::shared_timed_mutex> lock(x.mu);size_t work=0;hnswlib::BaseFilterFunctor* filter=nullptr;BitsetFilter bf(allow_bits,word_count);if(allow_bits!=nullptr){filter=&bf;}auto hits=x.graph->searchKnnQuery(v,k,filter,std::max(k,ef),&work);*count=hits.size();int j=0;while(!hits.empty()){if(dists!=nullptr){dists[j]=hits.top().first;}ids[j]=hits.top().second;j++;hits.pop();}*computations=work;return nullptr;}catch(const std::exception& e){return fail(e);}}
static inline bool resolve_internal_id(const hnswlib::HierarchicalNSW<float>& g, uint64_t lbl, hnswlib::tableint& out_id) {
 if (lbl > 0 && lbl <= g.cur_element_count) {
  hnswlib::tableint guess = static_cast<hnswlib::tableint>(lbl - 1);
  if (g.getExternalLabel(guess) == static_cast<hnswlib::labeltype>(lbl)) {
   out_id = guess;
   return true;
  }
 }
 auto it = g.label_lookup_.find(static_cast<hnswlib::labeltype>(lbl));
 if (it == g.label_lookup_.end()) return false;
 out_id = it->second;
 return true;
}
char* ann_exact_search_labels(void* p,const float* v,const uint64_t* labels,int label_count,int k,uint64_t* out_ids,float* out_dists,int* out_count,uint64_t* computations){
 try{
  auto& x = *static_cast<Index*>(p);
  std::shared_lock<std::shared_timed_mutex> lock(x.mu);
  auto& g = *x.graph;
  auto dist_fn = g.fstdistfunc_;
  void* dist_param = g.dist_func_param_;
  using Pair = std::pair<float, uint64_t>;
  std::priority_queue<Pair> heap;
  uint64_t work = 0;
  for (int i = 0; i < label_count; i++) {
   uint64_t lbl = labels[i];
   hnswlib::tableint iid = 0;
   if (!resolve_internal_id(g, lbl, iid)) continue;
   float d = dist_fn(v, g.getDataByInternalId(iid), dist_param);
   work++;
   if (static_cast<int>(heap.size()) < k) {
    heap.emplace(d, lbl);
   } else if (d < heap.top().first || (d == heap.top().first && lbl < heap.top().second)) {
    heap.pop();
    heap.emplace(d, lbl);
   }
  }
  int n = static_cast<int>(heap.size());
  *out_count = n;
  for (int j = n - 1; j >= 0; j--) {
   out_dists[j] = heap.top().first;
   out_ids[j] = heap.top().second;
   heap.pop();
  }
  *computations = work;
  return nullptr;
 } catch(const std::exception& e) { return fail(e); }
}
char* ann_exact_search_bitset(void* p,const float* v,const uint64_t* allow_bits,uint64_t word_count,int k,uint64_t* out_ids,float* out_dists,int* out_count,uint64_t* computations){
 try{
  auto& x = *static_cast<Index*>(p);
  std::shared_lock<std::shared_timed_mutex> lock(x.mu);
  auto& g = *x.graph;
  auto dist_fn = g.fstdistfunc_;
  void* dist_param = g.dist_func_param_;
  using Pair = std::pair<float, uint64_t>;
  std::priority_queue<Pair> heap;
  uint64_t work = 0;
  for (uint64_t wi = 0; wi < word_count; wi++) {
   uint64_t w = allow_bits[wi];
   while (w != 0) {
    uint64_t bit = static_cast<uint64_t>(__builtin_ctzll(w));
    w &= w - 1;
    uint64_t lbl = (wi << 6) | bit;
    hnswlib::tableint iid = 0;
    if (!resolve_internal_id(g, lbl, iid)) continue;
    float d = dist_fn(v, g.getDataByInternalId(iid), dist_param);
    work++;
    if (static_cast<int>(heap.size()) < k) {
     heap.emplace(d, lbl);
    } else if (d < heap.top().first || (d == heap.top().first && lbl < heap.top().second)) {
     heap.pop();
     heap.emplace(d, lbl);
    }
   }
  }
  int n = static_cast<int>(heap.size());
  *out_count = n;
  for (int j = n - 1; j >= 0; j--) {
   out_dists[j] = heap.top().first;
   out_ids[j] = heap.top().second;
   heap.pop();
  }
  *computations = work;
  return nullptr;
 } catch(const std::exception& e) { return fail(e); }
}
char* ann_save(void* p,const char* path){try{auto& x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex> lock(x.mu);x.graph->saveIndex(path);return nullptr;}catch(const std::exception& e){return fail(e);}}
char* ann_load(void* p,const char* path){try{auto& x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex> lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");x.graph.reset(new hnswlib::HierarchicalNSW<float>(x.space.get(),path));return nullptr;}catch(const std::exception& e){return fail(e);}}
}

extern "C" {
char* ann_patch_begin(void*p){try{auto&x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex> lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");if(x.capture)throw std::runtime_error("patch already active");x.capture.reset(new journal::Capture{journal::meta(*x.graph),{}});x.graph->journal_before_change=[&x](uint32_t id){if(id<x.capture->before.count && !x.capture->old.count(id))x.capture->old.emplace(id,journal::image(*x.graph,id));};return nullptr;}catch(const std::exception&e){return fail(e);}}
char* ann_patch_finish(void*p,char**out,uint64_t*size){try{auto&x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex>lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");if(!x.capture)throw std::runtime_error("patch not active");auto patch=journal::finish(*x.graph,*x.capture);auto bytes=journal::encode(patch);journal::apply(*x.graph,patch,true);x.graph->journal_before_change=nullptr;x.capture.reset();*size=bytes.size();*out=(char*)malloc(*size);if(!*out)throw std::bad_alloc();memcpy(*out,bytes.data(),*size);return nullptr;}catch(const std::exception&e){return fail(e);}}
char* ann_patch_apply(void*p,const char*data,uint64_t size,int reverse){try{auto&x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex>lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");if(x.capture)throw std::runtime_error("active patch capture");auto patch=journal::decode(data,size);journal::apply(*x.graph,patch,reverse);return nullptr;}catch(const std::exception&e){return fail(e);}}
char* ann_meta_save(void*p,char**out,uint64_t*size){try{auto&x=*static_cast<Index*>(p);std::shared_lock<std::shared_timed_mutex>lock(x.mu);std::string bytes;journal::putmeta(bytes,journal::meta(*x.graph));*size=bytes.size();*out=(char*)malloc(*size);if(!*out)throw std::bad_alloc();memcpy(*out,bytes.data(),*size);return nullptr;}catch(const std::exception&e){return fail(e);}}
char* ann_meta_load(void*p,const char*data,uint64_t size){try{auto&x=*static_cast<Index*>(p);std::unique_lock<std::shared_timed_mutex>lock(x.mu);if(x.read_only)throw std::runtime_error("read-only mmap graph");journal::Reader r{data,(size_t)size};auto wanted=journal::getmeta(r);journal::validateMeta(*x.graph,wanted);auto actual=journal::meta(*x.graph);actual.random=wanted.random;if(r.left||!journal::equal(actual,wanted))throw std::runtime_error("snapshot metadata mismatch");std::istringstream in(wanted.random);in>>x.graph->level_generator_>>std::ws>>x.graph->update_probability_generator_;return nullptr;}catch(const std::exception&e){return fail(e);}}
}
