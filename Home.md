# go-ethereumのソースコードを読み解く

## debug

pritty printがあると便利

go-ethereumは[govendor](https://github.com/kardianos/govendor)を使っているので下記のコマンドでインストールしておくのをおすすめ

```sh
$ govendor fetch github.com/k0kubun/pp@=v2.3.0
```
[使い方](https://qiita.com/k0kubun/items/5150fcb5d0740309d1eb)

## geth

### urfave/cli

gethでつかっているcliライブラリ

* https://github.com/urfave/cli
* http://tweeeety.hateblo.jp/entry/2017/06/07/130831

### フラグ
フラグがとにかく多い...

* [フラグ一覧](01_00_flag_list)

### init
Genesisブロックを作成する

* [init](01_00_01_init)

### 起動
* [makeFullNode](01_01_makeFullNode)
* [startNode](01_02_startNode)

--------

## web3
* [call](02_01_00_call)
* [send](02_02_00_send)
