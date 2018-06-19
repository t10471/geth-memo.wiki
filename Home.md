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
