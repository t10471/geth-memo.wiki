transactionが発行されてbroadcastする流れ

送信側

```
INFO [06-15|21:23:57] Submitted transaction                    fullhash=0xaf8cc41bd9745db4f696f3e51d2013ec164523a7105eb95986b130c908519955 recipient=0x11A725282EE227fF2dDe2fD11055Cbe8F5961E39
worker update txsCh
peerSet PeersWithoutTx
peer AsyncSendTransactions
peer broadcast queuedTxs
peer SendTransactions
protoRW WriteMsg msg #2 (169 bytes)
rlpx WriteMsg msg #18 (169 bytes)
rlpxFrameRW WriteMsg msg #18 (169 bytes)
```

受信側

```
受信したことを記録する
peer MarkTransaction
他に伝搬するための処理
peerSet PeersWithoutTx

トランザクション受信イベントを受け取る
worker update txsCh

トランザクションを実行する(envはWorkerのこと)
env commitTransactions

トランザクションの実行を行う
	env.state.Prepare(tx.Hash(), common.Hash{}, env.tcount)
	err, logs := env.commitTransaction(tx, bc, coinbase, env.gasPool)
		中でenvにトランザクションと実行結果(receipt)を保存している
		env.txs = append(env.txs, tx)
		env.receipts = append(env.receipts, receipt)
```