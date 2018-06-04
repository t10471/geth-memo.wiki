# makeFullNode

## makeFullNode > makeConfigNode

* configを作成
```go
func makeConfigNode(ctx *cli.Context) (*node.Node, gethConfig) {
	...
	cfg := gethConfig{
		Eth:       eth.DefaultConfig,
		Shh:       whisper.DefaultConfig,
		Node:      defaultNodeConfig(),
		Dashboard: dashboard.DefaultConfig,
	}
	...
}
type gethConfig struct {
	Eth       eth.Config
	Shh       whisper.Config
	Node      node.Config
	Ethstats  ethstatsConfig
	Dashboard dashboard.Config
}
func defaultNodeConfig() node.Config {
	cfg := node.DefaultConfig
	cfg.Name = clientIdentifier
	cfg.Version = params.VersionWithCommit(gitCommit)
	cfg.HTTPModules = append(cfg.HTTPModules, "eth", "shh")
	cfg.WSModules = append(cfg.WSModules, "eth", "shh")
	cfg.IPCPath = "geth.ipc"
	return cfg
}
```

## makeFullNode > makeConfigNode > SetNodeConfig
```go
func SetNodeConfig(ctx *cli.Context, cfg *node.Config) {
	SetP2PConfig(ctx, &cfg.P2P)
	setIPC(ctx, cfg)
	setHTTP(ctx, cfg)
	setWS(ctx, cfg)
	setNodeUserIdent(ctx, cfg)
	...
	// cfgの設定が続く
}
```

## makeFullNode > makeConfigNode > SetNodeConfig > SetP2PConfig
```go
func SetP2PConfig(ctx *cli.Context, cfg *p2p.Config) {
	// PrivateKeyの設定
	setNodeKey(ctx, cfg)
	setNAT(ctx, cfg)
	setListenAddress(ctx, cfg)
	// Ethereum Discovery Protocol用のbootstrapノードの設定
	setBootstrapNodes(ctx, cfg)
	setBootstrapNodesV5(ctx, cfg)
	...
	// light mode (client or server) の判定
	// DiscoveryV5を使うか判定
	// developer mode (p2pしない) 判定
}
```

### makeFullNode > makeConfigNode > SetNodeConfig > SetP2PConfig > setIPC
* geth console等で使用するIPCPathを設定する

## makeFullNode > makeConfigNode > node.New
* AccountManagerを作る
```go
// New creates a new P2P node, ready for protocol registration.
func New(conf *Config) (*Node, error) {
	...
	// AccountManagerを作成する
	// amはaccountManager　　
	// ephemeralKeystoreはkeystoreのディレクトリパス
	am, ephemeralKeystore, err := makeAccountManager(conf)
	...
	return &Node{
		accman:            am,
		ephemeralKeystore: ephemeralKeystore,
		config:            conf,
		serviceFuncs:      []ServiceConstructor{},
		ipcEndpoint:       conf.IPCEndpoint(),
		httpEndpoint:      conf.HTTPEndpoint(),
		wsEndpoint:        conf.WSEndpoint(),
		eventmux:          new(event.TypeMux),
		log:               conf.Logger,
	}, nil
}
```

## makeFullNode > makeConfigNode > node.New > makeAccountManager

```go
func makeAccountManager(conf *Config) (*accounts.Manager, string, error) {
	// 設定の呼び出し
	scryptN, scryptP, keydir, err := conf.AccountConfig()
	var ephemeral string
	...
	// BackendとKeystoreを作成
	backends := []accounts.Backend{
		keystore.NewKeyStore(keydir, scryptN, scryptP),
	}
	...
	return accounts.NewManager(backends...), ephemeral, nil
}

// BackendとKeyStoreの型
type Backend interface {
	Wallets() []Wallet
	Subscribe(sink chan<- WalletEvent) event.Subscription
}
type KeyStore struct {
	storage  keyStore                     // keyStorePassphrase(現在はこれだけっぽい) keyの保存場所と保存方法の定義をもっている
	cache    *accountCache                // Accountのメモリ上に持っているもの
	changes  chan struct{}                // accountCacheの変更を検知するチャンネル
	unlocked map[common.Address]*unlocked // アンロックされているAccountのmap

	wallets     []accounts.Wallet       // ImpleはKeystoreWalletなど
	updateFeed  event.Feed              // walletの追加・削除を検知する Feedは1対多のサブスクリプションを提供する
	updateScope event.SubscriptionScope // サブスクリプションの購読を一度に購読解除する機能を提供
	updating    bool                    // notification loopが実行中かどうか

	mu sync.RWMutex
}
type accountCache struct {
	keydir   string
	watcher  *watcher
	mu       sync.Mutex
	all      accountsByURL
	byAddr   map[common.Address][]accounts.Account
	throttle *time.Timer
	notify   chan struct{}
	fileC    fileCache
}

type Wallet interface {
	...
}
// WalletのImplがkeystoreWallet
type keystoreWallet struct {
	account  accounts.Account
	keystore *KeyStore
}
type Account struct {
	Address common.Address `json:"address"` // keyに紐付いたEthereumのaccount address
	URL     URL            `json:"url"`     // オプション backendのリソースの場所を示すもの
}
```

## makeFullNode > makeConfigNode > node.New > makeAccountManager > NewKeyStore

```go
func NewKeyStore(keydir string, scryptN, scryptP int) *KeyStore {
	keydir, _ = filepath.Abs(keydir)
	ks := &KeyStore{storage: &keyStorePassphrase{keydir, scryptN, scryptP}}
	// accountCache,keystoreの生きているaccountの一覧,変更channelの登録
	// keystoreWalletをksに登録
	ks.init(keydir)
	return ks
}
```

## makeFullNode > makeConfigNode > node.New > makeAccountManager > NewManager

* BackendとKeyStoreを使ってAccountManagerを作成する 
* AccountManagerはWalletのイベント監視をしている
* Subscription・Feed・channelの関係が複雑...
  * event自体はchannelで受け取る
  * そのeventをFeedでpublishする
    * FeedはSubscriptionを複数登録している

```go
func NewManager(backends ...Backend) *Manager {
	// バックエンドからwalletを取得してURLでsortする
	// Backendは*keystore.KeyStoreと*usbwallet.Hub
	var wallets []Wallet
	...

	// バックエンドからのwallet notificationsをサブスクライブする
	updates := make(chan WalletEvent, 4*len(backends))
	subs := make([]event.Subscription, len(backends))
	for i, backend := range backends {
		// keystore walletの追加削除イベントをサブスクライブする
		subs[i] = backend.Subscribe(updates)
	}
	am := &Manager{
		backends: make(map[reflect.Type][]Backend),
		updaters: subs,
		updates:  updates,
		wallets:  wallets,
		quit:     make(chan chan error),
	}
	for _, backend := range backends {
		kind := reflect.TypeOf(backend)
		// keystore walletやusb wallet
		am.backends[kind] = append(am.backends[kind], backend)
	}
	// WalletEventを監視
	go am.update()
	return am
}

// updaters・updates・feedの関係がややこしい
// updaters(Subscription)はSubscriptionの集合を管理したいため
// updatesはWalletEventをうけとるため
// feedはsubscribeしてるものにpublishするため
type Manager struct {
	backends map[reflect.Type][]Backend // *keystore.KeyStoreと*usbwallet.Hub
	updaters []event.Subscription       // backend.Subscribe (まとめてUnsubscribeするための持ってる?)
	updates  chan WalletEvent           // WalletEvent (WalletArrived | WalletOpened | WalletDropped)
	wallets  []Wallet                   // KeyStoreの場合、keydirにある分

	feed event.Feed // walletのEventをpublish(一斉配信)する

	quit chan chan error
	lock sync.RWMutex
}

func (am *Manager) update() {
	defer func() {
		am.lock.Lock()
		for _, sub := range am.updaters {
			sub.Unsubscribe()
		}
		am.updaters = nil
		am.lock.Unlock()
	}()
	for {
		select {
		case event := <-am.updates:
			am.lock.Lock()
			switch event.Kind {
			case WalletArrived:
				am.wallets = merge(am.wallets, event.Wallet)
			case WalletDropped:
				am.wallets = drop(am.wallets, event.Wallet)
			}
			am.lock.Unlock()
			am.feed.Send(event)
		case errc := <-am.quit:
			errc <- nil
			return
		}
	}
}
```

* BackendのSubscribeはKeyStoreの。  
* WalletEventをFeedにしてSubscribeしてSubscriptionにして返す　　
* 定期的にWalletを更新する

```go
type Feed struct {
	once      sync.Once        // 初期化処理のときに1回だけ実行するため
	sendLock  chan struct{}    // Sendのロック
	removeSub chan interface{} // Unsbscribe用のSubscription
	sendCases caseList         // select caseで待つchannelの配列。1つめはremoveSub

	mu     sync.Mutex
	inbox  caseList            // 一旦inboxに入れて、SendでsendCasesに移す(Send発行までは対象にしたくないから?)
	etype  reflect.Type
	closed bool
}

type caseList []reflect.SelectCase

// keystore walletの追加削除イベントをサブスクライブする
func (ks *KeyStore) Subscribe(sink chan<- accounts.WalletEvent) event.Subscription {
	...
	// WalletEventをFeedに登録しSubscriptionとして返ってきたのをSubscriptionScopeとしてさらに登録
	sub := ks.updateScope.Track(ks.updateFeed.Subscribe(sink))
	...
	return sub
}
// generics無いのが辛い...
func (f *Feed) Subscribe(channel interface{}) Subscription {
	f.once.Do(f.init)

	chanval := reflect.ValueOf(channel)
	chantyp := chanval.Type()
	...
	sub := &feedSub{feed: f, channel: chanval, err: make(chan error, 1)}
	...
	cas := reflect.SelectCase{Dir: reflect.SelectSend, Chan: chanval}
	f.inbox = append(f.inbox, cas)
	return sub
}

func (ks *KeyStore) updater() {
	for {
		select {
		case <-ks.changes:
		case <-time.After(walletRefreshCycle):
		}
		// Walletの状態を調べて、walletsの状態を更新して
		// WalletDropped WalletArrivedのイベントを送信する(ks.updateFeed.Send(event))
		ks.refreshWallets()

		ks.mu.Lock()
		if ks.updateScope.Count() == 0 {
			ks.updating = false
			ks.mu.Unlock()
			return
		}
		ks.mu.Unlock()
	}
}
func (ks *KeyStore) refreshWallets() {
	...
	accs := ks.cache.accounts()
	wallets := make([]accounts.Wallet, 0, len(accs))
	events := []accounts.WalletEvent{}

	for _, account := range accs {
		// 古いwalletを消す(WalletDropped EVENTの追加)
		// 知らないwalletなら追加する(WalletArrived EVENTの追加)
		// 一致したら、ks.walletsをwalletsに追加
		...
	}
	// 残りをWalletDropped EVENTの追加にする　
	...
	// EVENTの発火
	for _, event := range events {
		ks.updateFeed.Send(event)
	}
}
```

## makeFullNode > makeConfigNode > SetEthConfig
```go
func SetEthConfig(ctx *cli.Context, stack *node.Node, cfg *eth.Config) {
	...
	// 1つ目はかならずKeyStore(他はUSB)
	ks := stack.AccountManager().Backends(keystore.KeyStoreType)[0].(*keystore.KeyStore)
	// マイニングの報酬を受け取るアドレスを設定する
	setEtherbase(ctx, ks, cfg)
	// GPO は Gas Price Oracle (Gas Priceを決める) gasprice.Configの設定をする
	setGPO(ctx, &cfg.GPO)
	setTxPool(ctx, &cfg.TxPool)
	setEthash(ctx, cfg)
	// flagによる設定のcfgに登録する
	// devフラグ指定時の設定はここにある
}

// eth/gasprice/gasprice.go
// Configという名前の構造体が多い...
type Config struct {
		Blocks     int
		Percentile int
		Default    *big.Int `toml:",omitempty"`
}

type TxPoolConfig struct {
	// ローカルのトランザクションはGasPriceがTxPool.gasPriceを無視する　(locals  *accountSetにトランザクションを入れておく)
	NoLocals  bool          // ローカルでトランザクションを発行するか?(localで発行したものは自ブロック作成時に優先させたいため)
	Journal   string        // ローカルトランザクションを保存しておくパス
	Rejournal time.Duration // pool.journal.rotateを呼ぶ間隔

	PriceLimit uint64 // poolに入れるgasPriceの最小値
	PriceBump  uint64 // 新しいトランザクションを既にあるトランザクションよりも優先順位をあげるために必要なgasPriceの割合

	AccountSlots uint64 // アカウントごとの保存できるトランザクション最少数
	GlobalSlots  uint64 // 全てのアカウントの保存できるトランザクションの最大数
	AccountQueue uint64 // Maximum number of non-executable transaction slots permitted per account
	GlobalQueue  uint64 // Maximum number of non-executable transaction slots for all accounts

	Lifetime time.Duration // Maximum amount of time non-executable transaction are queued
}
var DefaultTxPoolConfig = TxPoolConfig{
	Journal:   "transactions.rlp",
	Rejournal: time.Hour,

	PriceLimit: 1,
	PriceBump:  10,

	AccountSlots: 16,
	GlobalSlots:  4096,
	AccountQueue: 64,
	GlobalQueue:  1024,

	Lifetime: 3 * time.Hour,
}

// Config are the configuration parameters of the ethash.
type Config struct {
	CacheDir       string
	CachesInMem    int
	CachesOnDisk   int
	DatasetDir     string
	DatasetsInMem  int
	DatasetsOnDisk int
	PowMode        Mode
}

// Ethash is a consensus engine based on proot-of-work implementing the ethash
// algorithm.
type Ethash struct {
	config Config

	caches   *lru // In memory caches to avoid regenerating too often
	datasets *lru // In memory datasets to avoid regenerating too often

	// Mining related fields
	rand     *rand.Rand    // Properly seeded random source for nonces
	threads  int           // Number of threads to mine on if mining
	update   chan struct{} // Notification channel to update mining parameters
	hashrate metrics.Meter // Meter tracking the average hashrate

	// The fields below are hooks for testing
	shared    *Ethash       // Shared PoW verifier to avoid cache regeneration
	fakeFail  uint64        // Block number which fails PoW check even in fake mode
	fakeDelay time.Duration // Time delay to sleep for before returning from verify

	lock sync.Mutex // Ensures thread safety for the in-memory caches and mining fields
}

type TxPool struct {
	config       TxPoolConfig
	chainconfig  *params.ChainConfig
	chain        blockChain
	gasPrice     *big.Int
	txFeed       event.Feed
	scope        event.SubscriptionScope
	chainHeadCh  chan ChainHeadEvent
	chainHeadSub event.Subscription
	signer       types.Signer
	mu           sync.RWMutex

	currentState  *state.StateDB      // Current state in the blockchain head
	pendingState  *state.ManagedState // Pending state tracking virtual nonces
	currentMaxGas uint64              // Current gas limit for transaction caps

	locals  *accountSet // Set of local transaction to exempt from eviction rules
	journal *txJournal  // Journal of local transaction to back up to disk

	pending map[common.Address]*txList   // All currently processable transactions
	queue   map[common.Address]*txList   // Queued but non-processable transactions
	beats   map[common.Address]time.Time // Last heartbeat from each known account
	all     *txLookup                    // All transactions to allow lookups
	priced  *txPricedList                // All transactions sorted by price

	wg sync.WaitGroup // for shutdown sync

	homestead bool
}
```