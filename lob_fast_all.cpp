// ==========================================================
//  Stand-alone build configuration  (fixes GCC 13 / C++20)
// ==========================================================

#include <asio.hpp>
#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>

// ---- Standard + third-party ----
#include <iostream>
#include <thread>
#include <mutex>
#include <shared_mutex>
#include <queue>
#include <vector>
#include <string>

#include <nlohmann/json.hpp>
#include <cpr/cpr.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
#include <pybind11/numpy.h>

// ---- Short namespace aliases ----
namespace py = pybind11;
using json = nlohmann::json;


///////////////////////////////////////////////////////////////
// ----------------- OrderBookFast (as you had) --------------
///////////////////////////////////////////////////////////////

struct Order {
    uint64_t id;
    uint32_t next;
    uint32_t prev;
    int32_t  shares;
    int32_t  price;
    uint8_t  side;      // 0=buy,1=sell
    uint8_t  alive;     // 1 live, 0 recycled
    uint64_t entry_time;
    uint64_t event_time;
};

struct Level {
    uint32_t head{std::numeric_limits<uint32_t>::max()};
    uint32_t tail{std::numeric_limits<uint32_t>::max()};
    int32_t  total_volume{0};
    int32_t  order_count{0};
};

static inline bool is_null(uint32_t x){ return x==std::numeric_limits<uint32_t>::max(); }

// ---------- Safe open addressing map with tombstones ----------
struct IdMap {
    enum State : uint8_t { EMPTY=0, OCCUPIED=1, TOMBSTONE=2 };
    struct Slot {
        uint64_t id{0};
        uint32_t idx{std::numeric_limits<uint32_t>::max()};
        uint8_t  state{EMPTY};
    };

    std::vector<Slot> table;
    uint32_t mask{0};
    uint32_t size_occ{0};
    uint32_t size_tombs{0};

    IdMap() = default;
    explicit IdMap(uint32_t cap_pow2){
        table.assign(cap_pow2, {});
        mask = cap_pow2 - 1;
        size_occ = size_tombs = 0;
    }

    static inline uint64_t mix(uint64_t x){
        x ^= x >> 33; x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33; x *= 0xc4ceb9fe1a85ec53ULL;
        x ^= x >> 33; return x;
    }

    inline void maybe_rehash() {
        if (size_occ*3 > (uint32_t)table.size()*2 || size_tombs*3 > (uint32_t)table.size()) {
            rehash((uint32_t)table.size() << 1);
        }
    }

    void rehash(uint32_t new_cap_pow2){
        std::vector<Slot> old = std::move(table);
        table.assign(new_cap_pow2, {});
        mask = new_cap_pow2 - 1;
        size_occ = size_tombs = 0;
        for (auto &s : old) if (s.state == OCCUPIED) insert(s.id, s.idx);
    }

    void insert(uint64_t id, uint32_t idx){
        maybe_rehash();
        uint64_t h = mix(id);
        uint32_t p = (uint32_t)h & mask;
        uint32_t first_tomb = std::numeric_limits<uint32_t>::max();
        for (;;) {
            auto &s = table[p];
            if (s.state == EMPTY) {
                uint32_t t = (first_tomb!=std::numeric_limits<uint32_t>::max()) ? first_tomb : p;
                auto &d = table[t];
                d.id = id; d.idx = idx; d.state = OCCUPIED;
                if (first_tomb!=std::numeric_limits<uint32_t>::max()) size_tombs--;
                size_occ++;
                return;
            } else if (s.state == TOMBSTONE) {
                if (first_tomb == std::numeric_limits<uint32_t>::max()) first_tomb = p;
            } else if (s.state == OCCUPIED && s.id == id) {
                throw std::invalid_argument("duplicate id");
            }
            p = (p + 1) & mask;
        }
    }

    bool find(uint64_t id, uint32_t& out_idx) const {
        uint64_t h = mix(id);
        uint32_t p = (uint32_t)h & mask;
        for (;;) {
            const auto &s = table[p];
            if (s.state == EMPTY) return false;           // end of probe
            if (s.state == OCCUPIED && s.id == id) { out_idx = s.idx; return true; }
            p = (p + 1) & mask;
        }
    }

    bool erase(uint64_t id){
        uint64_t h = mix(id);
        uint32_t p = (uint32_t)h & mask;
        for (;;) {
            auto &s = table[p];
            if (s.state == EMPTY) return false;
            if (s.state == OCCUPIED && s.id == id) {
                s.state = TOMBSTONE;
                s.id = 0; s.idx = std::numeric_limits<uint32_t>::max();
                size_occ--; size_tombs++;
                return true;
            }
            p = (p + 1) & mask;
        }
    }
};

// ---------- Bitset ----------
struct Bitset {
    std::vector<uint64_t> blocks;
    int64_t nbits{0};
    void init(int64_t n){ nbits = n; blocks.assign((n + 63) >> 6, 0ULL); }
    inline void set(int64_t i){ blocks[(size_t)i>>6] |= (1ULL << (i & 63)); }
    inline void clear(int64_t i){ blocks[(size_t)i>>6] &= ~(1ULL << (i & 63)); }
    inline bool test(int64_t i) const { return (blocks[(size_t)i>>6] >> (i & 63)) & 1ULL; }

    int64_t find_lsb_from(int64_t start) const {
        if (start < 0) start = 0;
        if (start >= nbits) return -1;
        size_t b = (size_t)start >> 6;
        int off = (int)(start & 63);
        uint64_t w = blocks[b] & (~0ULL << off);
        if (w){
#if defined(__GNUC__)
            return (int64_t)(b*64 + __builtin_ctzll(w));
#else
            int tz=0; while(((w>>tz)&1ULL)==0ULL) ++tz; return (int64_t)(b*64 + tz);
#endif
        }
        for (size_t bb=b+1; bb<blocks.size(); ++bb){
            if (blocks[bb]){
#if defined(__GNUC__)
                return (int64_t)(bb*64 + __builtin_ctzll(blocks[bb]));
#else
                int tz=0; uint64_t ww=blocks[bb]; while(((ww>>tz)&1ULL)==0ULL) ++tz; return (int64_t)(bb*64 + tz);
#endif
            }
        }
        return -1;
    }

    int64_t find_msb_from(int64_t start) const {
        if (start < 0) return -1;
        if (start >= nbits) start = nbits - 1;
        size_t b = (size_t)start >> 6;
        int off = (int)(start & 63);
        uint64_t mask = (off==63) ? ~0ULL : ((1ULL << (off+1)) - 1ULL);
        uint64_t w = blocks[b] & mask;
        if (w){
#if defined(__GNUC__)
            int lz = __builtin_clzll(w);
            int msb = 63 - lz;
            return (int64_t)(b*64 + msb);
#else
            int msb=63; while(((w>>msb)&1ULL)==0ULL) --msb; return (int64_t)(b*64 + msb);
#endif
        }
        for (int64_t bb=(int64_t)b-1; bb>=0; --bb){
            if (blocks[(size_t)bb]){
#if defined(__GNUC__)
                int lz = __builtin_clzll(blocks[(size_t)bb]);
                int msb = 63 - lz;
                return (int64_t)(bb*64 + msb);
#else
                int msb=63; uint64_t ww=blocks[(size_t)bb]; while(((ww>>msb)&1ULL)==0ULL) --msb; return (int64_t)(bb*64 + msb);
#endif
            }
        }
        return -1;
    }
};

class OrderBookFast {
public:
    OrderBookFast(int min_price, int max_price, uint32_t max_orders_pow2=1<<20)
    : min_price_(min_price), max_price_(max_price),
      span_(max_price - min_price + 1),
      bids_(span_), asks_(span_),
      idmap_(max_orders_pow2),
      pool_(max_orders_pow2), free_head_(0),
      best_bid_i_(-1), best_ask_i_(-1)
    {
        if (min_price_ >= max_price_) throw std::invalid_argument("min_price < max_price required");
        if ((max_orders_pow2 & (max_orders_pow2-1)) != 0) throw std::invalid_argument("max_orders_pow2 must be power of two");
        active_bids_.init(span_);
        active_asks_.init(span_);
        for (uint32_t i=0;i<max_orders_pow2;i++){
            pool_[i].alive = 0;
            pool_[i].next = i+1;
        }
        pool_[max_orders_pow2-1].next = std::numeric_limits<uint32_t>::max();
        free_head_ = 0;
    }

    void add(uint64_t id, bool is_buy, int shares, int price,
             uint64_t entry_time=0, uint64_t event_time=0) {
        if (shares<=0) throw std::invalid_argument("shares>0");
        if (price < min_price_ || price > max_price_) throw std::invalid_argument("price out of range");
        uint32_t idx_dummy;
        if (idmap_.find(id, idx_dummy)) throw std::invalid_argument("duplicate id");

        uint32_t idx = alloc_();
        Order& o = pool_[idx];
        o.id=id; o.side=is_buy?0:1; o.shares=shares; o.price=price;
        o.entry_time=entry_time; o.event_time=event_time; o.alive=1;
        o.next=o.prev=std::numeric_limits<uint32_t>::max();

        auto &levels = is_buy ? bids_ : asks_;
        auto &bits   = is_buy ? active_bids_ : active_asks_;
        Level &lvl = levels[price_idx_(price)];

        bool was_empty = (lvl.order_count==0);
        if (was_empty) { bits.set(price_idx_(price)); }

        if (is_null(lvl.head)) { lvl.head = lvl.tail = idx; }
        else { pool_[lvl.tail].next = idx; o.prev = lvl.tail; lvl.tail = idx; }

        lvl.total_volume += shares;
        lvl.order_count  += 1;
        idmap_.insert(id, idx);

        if (is_buy){
            if (best_bid_i_ < 0 || price_idx_(price) > best_bid_i_) best_bid_i_ = price_idx_(price);
        } else {
            if (best_ask_i_ < 0 || price_idx_(price) < best_ask_i_) best_ask_i_ = price_idx_(price);
        }
    }

    std::tuple<uint64_t,int,int,std::string> cancel(uint64_t id){
        uint32_t idx;
        if(!idmap_.find(id, idx)) throw std::invalid_argument("unknown id");
        Order& o = pool_[idx];
        if (!o.alive) throw std::logic_error("already canceled");
        auto &levels = (o.side==0) ? bids_ : asks_;
        auto &bits   = (o.side==0) ? active_bids_ : active_asks_;
        Level &lvl = levels[price_idx_(o.price)];
        int pi = price_idx_(o.price);

        if (!is_null(o.prev)) pool_[o.prev].next = o.next;
        if (!is_null(o.next)) pool_[o.next].prev = o.prev;
        if (lvl.head == idx)  lvl.head = o.next;
        if (lvl.tail == idx)  lvl.tail = o.prev;

        lvl.total_volume -= o.shares;
        lvl.order_count  -= 1;

        uint64_t oid = o.id; int canceled = o.shares; int price = o.price;
        std::string side = (o.side==0) ? "buy":"sell";

        o.alive = 0; free_(idx);
        idmap_.erase(oid);

        if (lvl.order_count==0){
            lvl.head = lvl.tail = std::numeric_limits<uint32_t>::max();
            lvl.total_volume = 0;
            bits.clear(pi);
            if (o.side==0 && best_bid_i_ == pi){
                best_bid_i_ = active_bids_.find_msb_from(pi-1);
            } else if (o.side==1 && best_ask_i_ == pi){
                best_ask_i_ = active_asks_.find_lsb_from(pi+1);
            }
        }
        return {oid, canceled, price, side};
    }

    std::vector<std::tuple<uint64_t,int,int>> execute(bool aggressing_buy, int shares){
        std::vector<std::tuple<uint64_t,int,int>> out;
        execute_core(aggressing_buy, shares, &out);
        return out;
    }

    int execute_fast(bool aggressing_buy, int shares){
        return execute_core(aggressing_buy, shares, nullptr);
    }

    std::pair<int,int> best_bid() const {
        if (best_bid_i_ < 0) return {0,0};
        const Level &lvl = bids_[(size_t)best_bid_i_];
        return {idx_price_(best_bid_i_), lvl.total_volume};
    }
    std::pair<int,int> best_ask() const {
        if (best_ask_i_ < 0) return {0,0};
        const Level &lvl = asks_[(size_t)best_ask_i_];
        return {idx_price_(best_ask_i_), lvl.total_volume};
    }

    int volume_at_limit(bool is_buy, int price) const {
        if (price<min_price_ || price>max_price_) return 0;
        const auto &levels = is_buy ? bids_ : asks_;
        return levels[price_idx_(price)].total_volume;
    }

    std::vector<std::tuple<int,int,int>> depth(bool is_buy, int levels_n) const {
        std::vector<std::tuple<int,int,int>> out;
        if (levels_n<=0) return out;
        if (is_buy){
            for (int i = best_bid_i_; i>=0 && (int)out.size()<levels_n; --i){
                if (!active_bids_.test(i)) continue;
                const Level &lvl = bids_[(size_t)i];
                if (lvl.order_count>0) out.emplace_back(idx_price_(i), lvl.total_volume, lvl.order_count);
            }
        } else {
            for (int i = best_ask_i_; i<span_ && (int)out.size()<levels_n; ++i){
                if (!active_asks_.test(i)) continue;
                const Level &lvl = asks_[(size_t)i];
                if (lvl.order_count>0) out.emplace_back(idx_price_(i), lvl.total_volume, lvl.order_count);
            }
        }
        return out;
    }

    // NumPy helpers kept minimal for compatibility with your Python paths
    void add_batch_np(py::array_t<uint64_t, py::array::c_style | py::array::forcecast> ids,
                      py::array_t<uint8_t,  py::array::c_style | py::array::forcecast> sides,
                      py::array_t<int32_t,  py::array::c_style | py::array::forcecast> shares,
                      py::array_t<int32_t,  py::array::c_style | py::array::forcecast> prices)
    {
        if (!(ids.ndim()==1 && sides.ndim()==1 && shares.ndim()==1 && prices.ndim()==1))
            throw std::invalid_argument("add_batch_np: all inputs must be 1D arrays");
        if (!(ids.shape(0)==sides.shape(0) && ids.shape(0)==shares.shape(0) && ids.shape(0)==prices.shape(0)))
            throw std::invalid_argument("add_batch_np: input size mismatch");

        auto ptr_id = ids.data();
        auto ptr_sd = sides.data();
        auto ptr_sh = shares.data();
        auto ptr_pr = prices.data();
        ssize_t n = ids.shape(0);

        for (ssize_t i=0;i<n;++i){
            try {
                add(ptr_id[i], ptr_sd[i]!=0, ptr_sh[i], ptr_pr[i]);
            } catch (...) { /* ignore duplicate or bad adds */ }
        }
    }

    void cancel_batch_np(py::array_t<uint64_t, py::array::c_style | py::array::forcecast> ids)
    {
        if (ids.ndim()!=1)
            throw std::invalid_argument("cancel_batch_np: 1D array expected");

        auto ptr = ids.data();
        ssize_t n = ids.shape(0);
        for (ssize_t i=0;i<n;++i){
            try {
                cancel(ptr[i]);
            } catch (...) { /* skip unknown ids */ }
        }
    }

    int min_price() const { return min_price_; }
    int max_price() const { return max_price_; }

private:
    int min_price_, max_price_, span_;
    std::vector<Level> bids_, asks_;
    Bitset active_bids_, active_asks_;

    IdMap idmap_;
    std::vector<Order> pool_;
    uint32_t free_head_;

    int best_bid_i_;
    int best_ask_i_;

    inline int price_idx_(int price) const { return price - min_price_; }
    inline int idx_price_(int idx) const { return min_price_ + idx; }

    uint32_t alloc_(){
        if (free_head_==std::numeric_limits<uint32_t>::max()) throw std::runtime_error("order pool exhausted");
        uint32_t idx = free_head_;
        free_head_ = pool_[idx].next;
        return idx;
    }
    void free_(uint32_t idx){
        pool_[idx].next = free_head_;
        pool_[idx].alive = 0;
        free_head_ = idx;
    }

    int execute_core(bool aggressing_buy, int shares, std::vector<std::tuple<uint64_t,int,int>>* fills){
        if (shares<=0) return 0;
        int remaining = shares;

        int &best_i = aggressing_buy ? best_ask_i_ : best_bid_i_;
        auto &levels = aggressing_buy ? asks_ : bids_;
        auto &bits   = aggressing_buy ? active_asks_ : active_bids_;

        while (remaining>0 && best_i >= 0){
            Level &lvl = levels[(size_t)best_i];
            uint32_t cur = lvl.head;
            while (!is_null(cur) && remaining>0){
                Order &o = pool_[cur];
                int take = (o.shares < remaining) ? o.shares : remaining;
                o.shares -= take;
                remaining -= take;
                lvl.total_volume -= take;
                if (fills) fills->emplace_back(o.id, take, o.price);

                uint32_t next = o.next;
                if (o.shares == 0){
                    if (!is_null(o.prev)) pool_[o.prev].next = o.next;
                    if (!is_null(o.next)) pool_[o.next].prev = o.prev;
                    if (lvl.head == cur)  lvl.head = o.next;
                    if (lvl.tail == cur)  lvl.tail = o.prev;
                    lvl.order_count -= 1;

                    idmap_.erase(o.id);
                    o.alive = 0; free_(cur);
                }
                cur = next;
            }
            if (lvl.order_count==0){
                lvl.head = lvl.tail = std::numeric_limits<uint32_t>::max();
                lvl.total_volume = 0;
                bits.clear(best_i);
                best_i = aggressing_buy
                       ? active_asks_.find_lsb_from(best_i+1)
                       : active_bids_.find_msb_from(best_i-1);
            } else {
                break;
            }
        }
        return shares - remaining;
    }
};

///////////////////////////////////////////////////////////////
// ----------------- BinanceFeeder in C++ --------------------
///////////////////////////////////////////////////////////////

static inline int to_ticks(double price, int tick){ return (int)std::llround(price * (double)tick); }

struct PairHash {
    size_t operator()(const std::pair<uint8_t,int>& k) const noexcept {
        return std::hash<uint64_t>{}(((uint64_t)k.first<<56) ^ (uint64_t)(uint32_t)k.second);
    }
};

// Thread-safe queue (simple)
template<typename T>
class TSQueue {
public:
    void push(T v){
        std::lock_guard<std::mutex> lk(mx_);
        q_.push_back(std::move(v));
        cv_.notify_one();
    }
    bool try_pop(T& out){
        std::lock_guard<std::mutex> lk(mx_);
        if (q_.empty()) return false;
        out = std::move(q_.front());
        q_.pop_front();
        return true;
    }
    bool wait_pop(T& out, std::atomic<bool>& running){
        std::unique_lock<std::mutex> lk(mx_);
        cv_.wait(lk, [&]{ return !q_.empty() || !running.load(); });
        if (q_.empty()) return false;
        out = std::move(q_.front());
        q_.pop_front();
        return true;
    }
    void clear(){
        std::lock_guard<std::mutex> lk(mx_);
        q_.clear();
    }
private:
    std::mutex mx_;
    std::condition_variable cv_;
    std::deque<T> q_;
};

class BinanceFeeder {
public:
    BinanceFeeder(std::string symbol, int tick, int levels, int window_bps, double stats_interval_sec=2.0)
    : symbol_(std::move(symbol))
    , tick_(tick)
    , levels_(levels)
    , window_bps_(window_bps)
    , stats_interval_(stats_interval_sec)
    , ws_url_("wss://stream.binance.com:9443/ws/" + to_lower(symbol_) + "@depth@100ms")
    , last_update_id_(0)
    , side_bid_(0), side_ask_(1)
    , side_checked_(false)
    , bad_spread_count_(0)
    , running_(false)
    {}

    // Python-visible API
    void start(){
        if (running_.exchange(true)) return;

        // fresh state
        {
            std::lock_guard<std::mutex> lk(state_mx_);
            agg_id_.clear(); agg_size_.clear();
            next_id_ = 1;
            stats_adds_ = stats_cancels_ = stats_updates_ = 0;
            queue_.clear();
        }

        // Launch threads
        proc_thread_ = std::thread([this]{ this->process_loop(); });
        ws_thread_   = std::thread([this]{ this->ws_loop(); });
    }

    void stop(){
        if (!running_.exchange(false)) return;
        // wake waiting threads
        queue_.push(json::object());
        // Join
        if (ws_thread_.joinable()) ws_thread_.join();
        if (proc_thread_.joinable()) proc_thread_.join();
    }

    ~BinanceFeeder(){ stop(); }

    py::dict stats(){
        std::shared_lock<std::shared_mutex> lk(book_mx_);
        auto now = std::chrono::steady_clock::now();
        py::dict d;
        d["adds"]    = stats_adds_.load();
        d["cancels"] = stats_cancels_.load();
        d["updates"] = stats_updates_.load();
        if (book_) {
            auto bb = book_->best_bid();
            auto ba = book_->best_ask();
            double bid = (double)bb.first / (double)tick_;
            double ask = (double)ba.first / (double)tick_;
            double spread = (ask>0 && bid>0) ? (ask - bid) : 0.0;

            double vol_bid=0.0, vol_ask=0.0;
            for (auto& kv : agg_size_) {
                if (kv.first.first == side_bid_) vol_bid += (double)kv.second / 1'000'000.0;
                else                              vol_ask += (double)kv.second / 1'000'000.0;
            }
            d["bid"] = bid;
            d["ask"] = ask;
            d["spread"] = std::max(0.0, spread);
            d["vol_bid"] = vol_bid;
            d["vol_ask"] = vol_ask;
        }
        return d;
    }

    py::dict best_prices(){
        std::shared_lock<std::shared_mutex> lk(book_mx_);
        py::dict d;
        if (!book_) return d;
        auto bb = book_->best_bid();
        auto ba = book_->best_ask();
        d["bid_price"]  = (double)bb.first / (double)tick_;
        d["bid_size"]   = bb.second / 1.0e6;
        d["ask_price"]  = (double)ba.first / (double)tick_;
        d["ask_size"]   = ba.second / 1.0e6;
        return d;
    }

private:
    // ---------- helpers ----------
    static std::string to_lower(std::string s){
        for (auto& c: s) c = (char)std::tolower((unsigned char)c);
        return s;
    }

    static std::vector<std::pair<double,double>> parse_side(const json& side){
        std::vector<std::pair<double,double>> out;
        if (!side.is_array()) return out;
        out.reserve(side.size());
        for (const auto& x : side){
            if (x.size()>=2) {
                double p = std::stod((std::string)x[0]);
                double q = std::stod((std::string)x[1]);
                out.emplace_back(p,q);
            }
        }
        return out;
    }

    void detect_side_encoding() {
        // Small synthetic check as in Python.
        OrderBookFast t(0, 1'000'000, 1<<10);
        // assumption A: 0=bid, 1=ask
        t.add(1, true, 1, 100);
        t.add(2, false,1, 101);
        auto bb = t.best_bid(); auto ba = t.best_ask();
        if (bb.first==100 && ba.first==101){ side_bid_=0; side_ask_=1; side_checked_=true; return; }

        OrderBookFast u(0, 1'000'000, 1<<10);
        // assumption B: 1=bid, 0=ask (flip bool)
        u.add(1, false,1, 100); // bool=false -> side=1 stored
        u.add(2, true, 1, 101); // bool=true  -> side=0 stored
        auto bb2 = u.best_bid(); auto ba2 = u.best_ask();
        if (bb2.first==100 && ba2.first==101){ side_bid_=1; side_ask_=0; side_checked_=true; return; }

        throw std::runtime_error("Could not detect side encoding");
    }

    void init_range_from_snapshot(const std::vector<std::pair<double,double>>& bids,
                                  const std::vector<std::pair<double,double>>& asks) {
        if (!side_checked_) detect_side_encoding();

        double mid;
        if (!bids.empty() && !asks.empty()) mid = (bids[0].first + asks[0].first)/2.0;
        else if (!bids.empty()) mid = bids[0].first;
        else mid = 100.0;

        double lo = mid * (1.0 - (double)window_bps_/10000.0);
        double hi = mid * (1.0 + (double)window_bps_/10000.0);
        min_p_ = to_ticks(lo, tick_);
        max_p_ = to_ticks(hi, tick_);
        if (min_p_ >= max_p_) { min_p_ = to_ticks(mid*0.9, tick_); max_p_ = to_ticks(mid*1.1, tick_); }

        std::unique_lock<std::shared_mutex> lk(book_mx_);
        book_ = std::make_unique<OrderBookFast>(min_p_, max_p_, 1u<<21);
        agg_id_.clear(); agg_size_.clear(); next_id_ = 1;
    }

    void add_batch(uint8_t side_enc, const std::vector<std::pair<double,double>>& side){
        if (side.empty()) return;
        std::unique_lock<std::shared_mutex> lk(book_mx_);
        if (!book_) return;
        for (auto& [p,q] : side){
            int px = to_ticks(p, tick_);
            if (px < min_p_ || px > max_p_) continue;
            int qty = (int)std::llround(q * 1'000'000.0);
            if (qty <= 0) continue;
            uint64_t id = next_id_++;
            try {
                book_->add(id, (side_enc==side_bid_), qty, px);
                agg_id_[{side_enc, px}] = id;
                agg_size_[{side_enc, px}] = qty;
                stats_adds_.fetch_add(1, std::memory_order_relaxed);
            } catch (...) { /* ignore out-of-range/dup */ }
        }
    }

    void apply_snapshot(const std::vector<std::pair<double,double>>& bids,
                        const std::vector<std::pair<double,double>>& asks){
        add_batch(side_bid_, bids);
        add_batch(side_ask_, asks);
    }

    void apply_delta(const std::vector<std::pair<double,double>>& bids,
                     const std::vector<std::pair<double,double>>& asks){
        std::vector<uint64_t> to_cancel;
        struct AddRow{ uint8_t s; int px; int qty; };
        std::vector<AddRow> adds;

        {
            std::shared_lock<std::shared_mutex> rlk(book_mx_);
            if (!book_) return;
        }

        auto do_side = [&](uint8_t s, const std::vector<std::pair<double,double>>& arr){
            for (auto& [p,q] : arr){
                int px = to_ticks(p, tick_);
                if (px < min_p_ || px > max_p_) continue;
                int qty = (int)std::llround(q * 1'000'000.0);
                auto key = std::make_pair(s, px);
                auto it_id = agg_id_.find(key);
                if (qty <= 0){
                    if (it_id != agg_id_.end()){
                        to_cancel.push_back(it_id->second);
                        agg_id_.erase(it_id);
                        agg_size_.erase(key);
                    }
                } else {
                    if (it_id != agg_id_.end()){
                        to_cancel.push_back(it_id->second);
                    }
                    // stage new add
                    adds.push_back({s, px, qty});
                }
            }
        };

        do_side(side_bid_, bids);
        do_side(side_ask_, asks);

        if (!to_cancel.empty()){
            std::unique_lock<std::shared_mutex> lk(book_mx_);
            for (auto id: to_cancel){
                try { book_->cancel(id); stats_cancels_.fetch_add(1, std::memory_order_relaxed); }
                catch (...) {}
            }
        }
        if (!adds.empty()){
            std::unique_lock<std::shared_mutex> lk(book_mx_);
            for (auto& a: adds){
                uint64_t id = next_id_++;
                try {
                    book_->add(id, (a.s==side_bid_), a.qty, a.px);
                    agg_id_[{a.s, a.px}] = id;
                    agg_size_[{a.s, a.px}] = a.qty;
                    stats_adds_.fetch_add(1, std::memory_order_relaxed);
                } catch (...) {}
            }
        }

        recenter_if_needed();
    }

    void recenter_if_needed(){
        std::unique_lock<std::shared_mutex> lk(book_mx_);
        if (!book_) return;
        auto bb = book_->best_bid();
        auto ba = book_->best_ask();
        if (bb.first==0 || ba.first==0) return;
        double mid = ((double)bb.first + (double)ba.first) * 0.5 / (double)tick_;
        double lo = mid * (1.0 - (double)window_bps_/10000.0);
        double hi = mid * (1.0 + (double)window_bps_/10000.0);
        int lo_i = to_ticks(lo, tick_), hi_i = to_ticks(hi, tick_);
        if (lo_i >= min_p_ && hi_i <= max_p_) return;

        // Rebuild (for simplicity): create a new book range and re-add current aggregate levels
        int old_min = min_p_, old_max = max_p_;
        min_p_ = lo_i; max_p_ = hi_i;
        auto new_book = std::make_unique<OrderBookFast>(min_p_, max_p_, 1u<<21);

        // Re-add using agg_size_ (aggregate per price-level)
        for (auto& kv : agg_size_){
            auto key = kv.first; auto qty = kv.second;
            uint8_t s = key.first; int px = key.second;
            if (px < min_p_ || px > max_p_) continue;
            uint64_t id = next_id_++;
            try {
                new_book->add(id, (s==side_bid_), qty, px);
                agg_id_[{s, px}] = id;
            } catch (...) {}
        }
        book_.swap(new_book);
        (void)old_min; (void)old_max; // for debugging if needed
    }

    // ---------- REST snapshot / strict sync ----------
    bool fetch_snapshot(uint64_t& out_last_update_id,
                        std::vector<std::pair<double,double>>& out_bids,
                        std::vector<std::pair<double,double>>& out_asks)
    {
        std::string url = "https://api.binance.com/api/v3/depth?symbol="+symbol_+"&limit="+std::to_string(levels_);
        auto r = cpr::Get(cpr::Url{url}, cpr::Timeout{10000});
        if (r.status_code != 200) return false;
        auto j = json::parse(r.text, nullptr, true);
        if (!j.contains("lastUpdateId")) return false;
        out_last_update_id = j["lastUpdateId"].get<uint64_t>();
        out_bids = parse_side(j["bids"]);
        out_asks = parse_side(j["asks"]);
        return true;
    }

    bool is_overlap(uint64_t U, uint64_t u) const {
        return U <= last_update_id_ + 1 && (last_update_id_ + 1) <= u;
    }
    bool is_gap(uint64_t U) const {
        return U > last_update_id_ + 1;
    }

    void synchronize(){
        // 1) fetch snapshot
        uint64_t snap_id=0;
        std::vector<std::pair<double,double>> bids, asks;
        {
            bool ok = fetch_snapshot(snap_id, bids, asks);
            if (!ok) throw std::runtime_error("Snapshot fetch failed");
        }
        {
            std::lock_guard<std::mutex> lk(state_mx_);
            last_update_id_ = snap_id;
        }
        init_range_from_snapshot(bids, asks);
        apply_snapshot(bids, asks);

        // 2) wait for overlap and apply first live delta
        // consume queue until we find message with U..u spanning last_update_id_+1
        // discard messages with u <= last_update_id_
        for (;;){
            if (!running_) return;
            json m;
            if (!queue_.wait_pop(m, running_)) return;
            if (!m.is_object() || !m.contains("U") || !m.contains("u")) continue;
            uint64_t U = m["U"].get<uint64_t>();
            uint64_t u = m["u"].get<uint64_t>();
            if (u <= last_update_id_) continue;
            if (is_overlap(U, u)){
                auto b = parse_side(m["b"]);
                auto a = parse_side(m["a"]);
                apply_delta(b, a);
                {
                    std::lock_guard<std::mutex> lk(state_mx_);
                    last_update_id_ = u;
                }
                return; // ready for live
            }
            if (is_gap(U)){
                // refetch snapshot recursively
                return synchronize();
            }
            // else ignore (out-of-window)
        }
    }

    void live_loop(){
        using clock = std::chrono::steady_clock;
        auto t_last = clock::now();

        while (running_){
            json m;
            if (!queue_.wait_pop(m, running_)) break;
            if (!m.is_object() || !m.contains("U") || !m.contains("u")) continue;
            uint64_t U = m["U"].get<uint64_t>();
            uint64_t u = m["u"].get<uint64_t>();

            if (u <= last_update_id_) continue;
            if (is_gap(U)){ // lost sync
                // trigger resync by returning
                return;
            }
            if (!is_overlap(U, u)) continue;

            auto b = parse_side(m["b"]);
            auto a = parse_side(m["a"]);
            apply_delta(b, a);
            {
                std::lock_guard<std::mutex> lk(state_mx_);
                last_update_id_ = u;
                stats_updates_.fetch_add(1, std::memory_order_relaxed);
            }

            auto now = clock::now();
            if (std::chrono::duration<double>(now - t_last).count() >= stats_interval_){
                double spread = 0.0;
                double bid_p=0.0, ask_p=0.0;
                {   std::shared_lock<std::shared_mutex> lk(book_mx_);
                    if (book_){
                        auto bb = book_->best_bid();
                        auto ba = book_->best_ask();
                        bid_p = (double)bb.first / (double)tick_;
                        ask_p = (double)ba.first / (double)tick_;
                        spread = ask_p - bid_p;
                    }
                }
                if (spread <= 0.0) ++bad_spread_count_; else bad_spread_count_ = 0;
                if (bad_spread_count_ >= 3){
                    bad_spread_count_ = 0;
                    // force resync
                    return;
                }
                t_last = now;
            }
        }
    }

    void process_loop(){
        while (running_){
            try {
                synchronize();
                if (!running_) break;
                live_loop();
                if (!running_) break;
                // fallthrough ⇒ loop triggers re-synchronize
            } catch (const std::exception& e){
                // backoff a bit then try again
                std::this_thread::sleep_for(std::chrono::milliseconds(500));
            }
        }
    }

    // ---------- WS loop ----------
    using ws_client = websocketpp::client<websocketpp::config::asio_tls_client>;

    static websocketpp::lib::shared_ptr<asio::ssl::context> on_tls_init(){
        auto ctx = websocketpp::lib::make_shared<asio::ssl::context>(asio::ssl::context::tlsv12);
        try {
            ctx->set_options(asio::ssl::context::default_workarounds |
                             asio::ssl::context::no_sslv2 |
                             asio::ssl::context::no_sslv3 |
                             asio::ssl::context::no_tlsv1 |
                             asio::ssl::context::single_dh_use);
        } catch (...) {}
        return ctx;
    }

    void ws_loop(){
        while (running_){
            try {
                ws_client c;
                c.clear_access_channels(websocketpp::log::alevel::all);
                c.init_asio();
                c.set_tls_init_handler([&](websocketpp::connection_hdl){ return on_tls_init(); });

                c.set_open_handler([&](websocketpp::connection_hdl){
                    // connected
                });

                c.set_fail_handler([&](websocketpp::connection_hdl hdl){
                    // on fail, reconnect soon
                    c.close(hdl, websocketpp::close::status::normal, "");
                });

                c.set_message_handler([&](websocketpp::connection_hdl, ws_client::message_ptr msg){
                    // push to queue
                    try {
                        auto txt = msg->get_payload();
                        auto j = json::parse(txt, nullptr, true);
                        if (j.is_object() && j.contains("U") && j.contains("u")) {
                            queue_.push(std::move(j));
                        }
                    } catch (...) {}
                });

                websocketpp::lib::error_code ec;
                auto con = c.get_connection(ws_url_, ec);
                if (ec) throw std::runtime_error("ws get_connection failed: "+ec.message());
                c.connect(con);
                c.run();

            } catch (...) {
                if (!running_) break;
                std::this_thread::sleep_for(std::chrono::seconds(2));
            }
        }
    }

private:
    // config
    std::string symbol_;
    int tick_;
    int levels_;
    int window_bps_;
    double stats_interval_;
    std::string ws_url_;

    // state
    std::atomic<uint64_t> last_update_id_;
    int min_p_{0}, max_p_{0};

    // side encoding (auto-detected)
    uint8_t side_bid_;
    uint8_t side_ask_;
    bool side_checked_;

    // bad spread guard
    int bad_spread_count_;

    // book + aggregates
    std::unique_ptr<OrderBookFast> book_;
    std::shared_mutex book_mx_; // read mostly; write on updates/recenters

    // aggregate id/size
    std::unordered_map<std::pair<uint8_t,int>, uint64_t, PairHash> agg_id_;
    std::unordered_map<std::pair<uint8_t,int>, int, PairHash>      agg_size_;

    uint64_t next_id_{1};

    // threads
    std::thread ws_thread_;
    std::thread proc_thread_;
    std::atomic<bool> running_;
    TSQueue<json> queue_;
    std::mutex state_mx_;

    // stats
    std::atomic<uint64_t> stats_adds_{0};
    std::atomic<uint64_t> stats_cancels_{0};
    std::atomic<uint64_t> stats_updates_{0};
};

///////////////////////////////////////////////////////////////
// ----------------- pybind11 bindings -----------------------
///////////////////////////////////////////////////////////////

PYBIND11_MODULE(lob_fast, m) {
    m.doc() = "Ultra-fast LOB + Native Binance feeder";

    py::class_<OrderBookFast>(m, "OrderBookFast")
        .def(py::init<int,int,uint32_t>(), py::arg("min_price"), py::arg("max_price"),
             py::arg("max_orders_pow2")=(1u<<20))
        .def("add", &OrderBookFast::add, py::arg("id"), py::arg("is_buy"),
             py::arg("shares"), py::arg("price"),
             py::arg("entry_time")=0, py::arg("event_time")=0)
        .def("cancel", &OrderBookFast::cancel, py::arg("id"))
        .def("execute", &OrderBookFast::execute, py::arg("aggressing_buy"), py::arg("shares"))
        .def("execute_fast", &OrderBookFast::execute_fast, py::arg("aggressing_buy"), py::arg("shares"))
        .def("best_bid", &OrderBookFast::best_bid)
        .def("best_ask", &OrderBookFast::best_ask)
        .def("volume_at_limit", &OrderBookFast::volume_at_limit, py::arg("is_buy"), py::arg("price"))
        .def("depth", &OrderBookFast::depth, py::arg("is_buy"), py::arg("levels_n"))
        .def("add_batch_np", &OrderBookFast::add_batch_np, py::arg("ids"), py::arg("sides"),
             py::arg("shares"), py::arg("prices"))
        .def("cancel_batch_np", &OrderBookFast::cancel_batch_np, py::arg("ids"))
        .def("min_price", &OrderBookFast::min_price)
        .def("max_price", &OrderBookFast::max_price)
        ;

    py::class_<BinanceFeeder>(m, "BinanceFeeder")
        .def(py::init<std::string,int,int,int,double>(),
             py::arg("symbol"),
             py::arg("tick")=100,
             py::arg("levels")=500,
             py::arg("window_bps")=500,
             py::arg("stats_interval_sec")=2.0)
        .def("start", &BinanceFeeder::start)
        .def("stop",  &BinanceFeeder::stop)
        .def("stats", &BinanceFeeder::stats)
        .def("best_prices", &BinanceFeeder::best_prices);
}
