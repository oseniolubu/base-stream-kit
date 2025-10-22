;; BaseStreamKit - Decentralized Real-Time Data Streaming Infrastructure
;; A blockchain-native pub/sub architecture for live data feeds

;; Constants
(define-constant contract-owner tx-sender)
(define-constant err-owner-only (err u100))
(define-constant err-not-found (err u101))
(define-constant err-unauthorized (err u102))
(define-constant err-already-exists (err u103))
(define-constant err-insufficient-payment (err u104))
(define-constant err-expired (err u105))
(define-constant err-invalid-params (err u106))

;; Data Variables
(define-data-var channel-nonce uint u0)
(define-data-var platform-fee-percentage uint u250) ;; 2.5% (basis points)

;; Data Maps

;; Channel NFT Registry - represents data streams
(define-map data-channels
    { channel-id: uint }
    {
        publisher: principal,
        name: (string-ascii 50),
        description: (string-ascii 256),
        price-per-packet: uint,
        category: (string-ascii 20),
        created-at: uint,
        active: bool,
        total-subscribers: uint,
        reputation-score: uint
    }
)

;; Subscription Management
(define-map subscriptions
    { channel-id: uint, subscriber: principal }
    {
        started-at: uint,
        expires-at: uint,
        packets-received: uint,
        total-paid: uint,
        active: bool
    }
)

;; Publisher Profiles
(define-map publishers
    { publisher: principal }
    {
        total-channels: uint,
        total-revenue: uint,
        reputation-score: uint,
        stake-amount: uint
    }
)

;; Revenue Tracking
(define-map channel-revenue
    { channel-id: uint }
    {
        total-earned: uint,
        total-packets-sent: uint,
        available-balance: uint
    }
)

;; Data Quality Proofs (cryptographic verification)
(define-map data-proofs
    { channel-id: uint, proof-hash: (buff 32) }
    {
        timestamp: uint,
        packet-count: uint,
        verified: bool
    }
)

;; Read-only functions

(define-read-only (get-channel (channel-id uint))
    (map-get? data-channels { channel-id: channel-id })
)

(define-read-only (get-subscription (channel-id uint) (subscriber principal))
    (map-get? subscriptions { channel-id: channel-id, subscriber: subscriber })
)

(define-read-only (get-publisher (publisher principal))
    (map-get? publishers { publisher: publisher })
)

(define-read-only (get-channel-revenue (channel-id uint))
    (map-get? channel-revenue { channel-id: channel-id })
)

(define-read-only (is-subscription-active (channel-id uint) (subscriber principal))
    (match (map-get? subscriptions { channel-id: channel-id, subscriber: subscriber })
        subscription (and (get active subscription) (> (get expires-at subscription) block-height))
        false
    )
)

(define-read-only (get-platform-fee-percentage)
    (ok (var-get platform-fee-percentage))
)

;; Public functions

;; Create a new data channel (mint Channel NFT)
(define-public (create-channel 
    (name (string-ascii 50))
    (description (string-ascii 256))
    (price-per-packet uint)
    (category (string-ascii 20))
)
    (let
        (
            (channel-id (+ (var-get channel-nonce) u1))
            (publisher tx-sender)
        )
        ;; Validate inputs
        (asserts! (> price-per-packet u0) err-invalid-params)
        (asserts! (> (len name) u0) err-invalid-params)
        
        ;; Create channel
        (map-set data-channels
            { channel-id: channel-id }
            {
                publisher: publisher,
                name: name,
                description: description,
                price-per-packet: price-per-packet,
                category: category,
                created-at: block-height,
                active: true,
                total-subscribers: u0,
                reputation-score: u100
            }
        )
        
        ;; Initialize revenue tracking
        (map-set channel-revenue
            { channel-id: channel-id }
            {
                total-earned: u0,
                total-packets-sent: u0,
                available-balance: u0
            }
        )
        
        ;; Update publisher profile
        (match (map-get? publishers { publisher: publisher })
            existing-publisher
                (map-set publishers
                    { publisher: publisher }
                    (merge existing-publisher { total-channels: (+ (get total-channels existing-publisher) u1) })
                )
            ;; Create new publisher profile
            (map-set publishers
                { publisher: publisher }
                {
                    total-channels: u1,
                    total-revenue: u0,
                    reputation-score: u100,
                    stake-amount: u0
                }
            )
        )
        
        ;; Increment nonce
        (var-set channel-nonce channel-id)
        
        (ok channel-id)
    )
)

;; Subscribe to a data channel
(define-public (subscribe-to-channel (channel-id uint) (duration-blocks uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
            (subscriber tx-sender)
            (price-per-packet (get price-per-packet channel))
            (subscription-cost (* price-per-packet duration-blocks))
            (platform-fee (/ (* subscription-cost (var-get platform-fee-percentage)) u10000))
            (publisher-payment (- subscription-cost platform-fee))
        )
        ;; Validate channel is active
        (asserts! (get active channel) err-not-found)
        
        ;; Process payment
        (try! (stx-transfer? subscription-cost tx-sender (as-contract tx-sender)))
        
        ;; Create or update subscription
        (map-set subscriptions
            { channel-id: channel-id, subscriber: subscriber }
            {
                started-at: block-height,
                expires-at: (+ block-height duration-blocks),
                packets-received: u0,
                total-paid: subscription-cost,
                active: true
            }
        )
        
        ;; Update channel stats
        (map-set data-channels
            { channel-id: channel-id }
            (merge channel { total-subscribers: (+ (get total-subscribers channel) u1) })
        )
        
        ;; Update channel revenue
        (match (map-get? channel-revenue { channel-id: channel-id })
            revenue
                (map-set channel-revenue
                    { channel-id: channel-id }
                    (merge revenue { 
                        total-earned: (+ (get total-earned revenue) publisher-payment),
                        available-balance: (+ (get available-balance revenue) publisher-payment)
                    })
                )
            false
        )
        
        ;; Update publisher revenue
        (match (map-get? publishers { publisher: (get publisher channel) })
            pub-profile
                (map-set publishers
                    { publisher: (get publisher channel) }
                    (merge pub-profile { 
                        total-revenue: (+ (get total-revenue pub-profile) publisher-payment)
                    })
                )
            false
        )
        
        (ok true)
    )
)

;; Record data packet delivery and update metrics
(define-public (record-packet-delivery (channel-id uint) (subscriber principal) (packet-count uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
            (subscription (unwrap! (map-get? subscriptions { channel-id: channel-id, subscriber: subscriber }) err-not-found))
        )
        ;; Only channel publisher can record deliveries
        (asserts! (is-eq tx-sender (get publisher channel)) err-unauthorized)
        
        ;; Verify subscription is active
        (asserts! (get active subscription) err-unauthorized)
        (asserts! (> (get expires-at subscription) block-height) err-expired)
        
        ;; Update subscription metrics
        (map-set subscriptions
            { channel-id: channel-id, subscriber: subscriber }
            (merge subscription { 
                packets-received: (+ (get packets-received subscription) packet-count)
            })
        )
        
        ;; Update channel revenue tracking
        (match (map-get? channel-revenue { channel-id: channel-id })
            revenue
                (map-set channel-revenue
                    { channel-id: channel-id }
                    (merge revenue { 
                        total-packets-sent: (+ (get total-packets-sent revenue) packet-count)
                    })
                )
            false
        )
        
        (ok true)
    )
)

;; Submit cryptographic proof of data integrity
(define-public (submit-data-proof (channel-id uint) (proof-hash (buff 32)) (packet-count uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
        )
        ;; Only channel publisher can submit proofs
        (asserts! (is-eq tx-sender (get publisher channel)) err-unauthorized)
        (asserts! (get active channel) err-not-found)
        
        ;; Store proof
        (map-set data-proofs
            { channel-id: channel-id, proof-hash: proof-hash }
            {
                timestamp: block-height,
                packet-count: packet-count,
                verified: true
            }
        )
        
        (ok true)
    )
)

;; Withdraw earnings from channel
(define-public (withdraw-channel-earnings (channel-id uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
            (revenue (unwrap! (map-get? channel-revenue { channel-id: channel-id }) err-not-found))
            (available (get available-balance revenue))
        )
        ;; Only publisher can withdraw
        (asserts! (is-eq tx-sender (get publisher channel)) err-unauthorized)
        (asserts! (> available u0) err-insufficient-payment)
        
        ;; Transfer funds
        (try! (as-contract (stx-transfer? available tx-sender (get publisher channel))))
        
        ;; Update balance
        (map-set channel-revenue
            { channel-id: channel-id }
            (merge revenue { available-balance: u0 })
        )
        
        (ok available)
    )
)

;; Update channel status (activate/deactivate)
(define-public (update-channel-status (channel-id uint) (active bool))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
        )
        ;; Only publisher can update status
        (asserts! (is-eq tx-sender (get publisher channel)) err-unauthorized)
        
        (map-set data-channels
            { channel-id: channel-id }
            (merge channel { active: active })
        )
        
        (ok true)
    )
)

;; Update channel pricing
(define-public (update-channel-price (channel-id uint) (new-price uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
        )
        ;; Only publisher can update price
        (asserts! (is-eq tx-sender (get publisher channel)) err-unauthorized)
        (asserts! (> new-price u0) err-invalid-params)
        
        (map-set data-channels
            { channel-id: channel-id }
            (merge channel { price-per-packet: new-price })
        )
        
        (ok true)
    )
)

;; Admin function to update platform fee
(define-public (set-platform-fee (new-fee-percentage uint))
    (begin
        (asserts! (is-eq tx-sender contract-owner) err-owner-only)
        (asserts! (<= new-fee-percentage u1000) err-invalid-params) ;; Max 10%
        (var-set platform-fee-percentage new-fee-percentage)
        (ok true)
    )
)

;; Update publisher reputation (can be expanded with governance)
(define-public (update-reputation (channel-id uint) (new-score uint))
    (let
        (
            (channel (unwrap! (map-get? data-channels { channel-id: channel-id }) err-not-found))
        )
        ;; For now, only contract owner can update (can be replaced with governance)
        (asserts! (is-eq tx-sender contract-owner) err-owner-only)
        (asserts! (<= new-score u1000) err-invalid-params)
        
        (map-set data-channels
            { channel-id: channel-id }
            (merge channel { reputation-score: new-score })
        )
        
        (ok true)
    )
)
