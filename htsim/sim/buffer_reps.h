#ifndef CIRCULARBUFFERREPS_H
#define CIRCULARBUFFERREPS_H

#include <iostream>
#include <stdexcept>
#include <cstdint>

template <typename T> class CircularBufferREPS {
  private:
    struct Element {
        T value;
        bool isValid;
        uint16_t usable_lifetime = 0;   // [GAP-REPS] remaining reuse budget (drain-to-zero)
        uint64_t insert_timestamp = 0;  // [GAP-REPS] simtime_picosec when EV was cached

        Element() : value(T()), isValid(false), usable_lifetime(0), insert_timestamp(0) {}
    };

    Element *buffer; // Pointer to dynamically allocated buffer array
    int max_size;    // Size of the circular buffer
    int head = 0;    // Points to the next element to be written
    int tail = 0;    // Points to the next element to be read
    int count = 0;   // Number of elements in the buffer
    int head_forzen_mode = 0;
    int head_round = 0;
    int number_fresh_entropies = 0;

    bool frozen_mode = false;
    bool circle_mode = true;

  public:
    CircularBufferREPS(int bufferSize = 10); // Default size is 10
    ~CircularBufferREPS();
    void add(T element, uint64_t now_ps = 0); // [GAP-REPS] now_ps records insert_timestamp
    int evict_expired(uint64_t now_ps);       // [GAP-REPS] evict oldest valid EVs older than ev_ttl_ps
    T remove();
    T remove_earliest_fresh();
    T remove_earliest_round();
    T remove_frozen();
    bool is_valid_frozen();
    int getSize() const;
    int getNumberFreshEntropies() const;
    bool containsEntropy(uint16_t ev);
    int mostValidIdx() const;
    bool isEmpty() const;
    bool isFull() const;
    void print();
    void resetBuffer();
    int numValid() const;
    void setFrozenMode(bool mode) {
        if (repsUseFreezing) {
            // printf("Freezing mode on\n");
            frozen_mode = mode;
        }
    };
    bool isFrozenMode() { return frozen_mode; };
    static void setUseFreezing(bool enable_freezing_mode) { repsUseFreezing = enable_freezing_mode; };
    static void setBufferSize(int buff_size) { repsBufferSize = buff_size; };
    static void setUsableLifetime(int max_life) {
        // [GAP-REPS] Configure per-entry EV reuse budget (L >= 1; L = 1 is baseline REPS).
        repsMaxLifetimeEntropy = (max_life < 1) ? 1 : max_life;
        compressed_acks = (repsMaxLifetimeEntropy > 1);
    };
    static void setEvTtlPs(uint64_t ttl_ps) {
        // [GAP-REPS] Configure EV freshness TTL in picoseconds (0 disables freshness check).
        ev_ttl_ps = ttl_ps;
    };
    static bool repsUseFreezing;
    static int repsBufferSize;
    static int repsMaxLifetimeEntropy;
    static bool compressed_acks;        // [GAP-REPS] Legacy upstream flag; kept for compatibility (superseded by unified usable_lifetime >= 1)
    static uint64_t ev_ttl_ps;          // [GAP-REPS] 0 = freshness check disabled

    uint64_t can_enter_frozen_mode = 0;
    uint64_t can_exit_frozen_mode = 0;
    static uint64_t exit_freeze_after;


    uint64_t last_received_ack = 0;
    int explore_counter = 0;
};

#endif // CIRCULARBUFFERREPS_H
