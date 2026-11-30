# CaptureMob グローバル・トレード 中継サーバー（Render 用）

世界中のプレイヤーが、別々のシングルプレイワールドからでもモンスターを交換できるようにする、小さな中継サーバーです。
MOD（クライアント）は Java 標準の WebSocket でここへつなぎ、**交換の状態管理（提示・ロック・最終確認）はこのサーバーが行います**。

## 1. Render へのデプロイ

1. この `tools/trade-relay` フォルダを GitHub のリポジトリに置く（フォルダごと、またはリポジトリのルートに）。
2. Render の Dashboard → **New → Web Service** → そのリポジトリを選ぶ。
3. 設定:
   - Runtime: **Node**
   - Build Command: `npm install`
   - Start Command: `node server.js`
   - Health Check Path: `/health`
   - （`render.yaml` を置いてあるので、Blueprint でも作れます）
4. デプロイが終わると `https://xxxx.onrender.com` が発行されます。
5. MOD 側の接続先を、`wss://xxxx.onrender.com/ws` にします。
   - `TradeConst.java` の `DEFAULT_RELAY_URL` を書き換えてビルドする（配布するMODはこの方法）
   - または、起動引数 `-Dcapturemob.relay=wss://xxxx.onrender.com/ws` ／ 環境変数 `CAPTUREMOB_RELAY`（試すとき用）

### 無料プランについて
- 無料の Web Service は、しばらく使われないとスリープし、次の接続で起こすのに **30秒〜1分ほど**かかります。
  MOD は接続できるまで自動で再試行し、その間、画面上部に「サーバーに接続中…（初回は起動に30秒ほどかかる場合があります）」と流します。
- 合言葉交換・ランダム交換は、追加の設定なしで動きます。

### マジカル交換を使うには「保存先」が必要（どちらか1つ）
マジカル交換は、相手が見つかるまで（何時間・何日でも）預かりデータを覚えておく必要があります。
Render の無料プランはスリープ・再起動のたびにメモリもファイルも消えるため、**消えない保存先を設定していないと、サーバー自身が「マジカル交換は使えません」とMODへ知らせます**
（途中で消えると、個体が増殖・消失してしまうため、安全のために止めています）。

**A. Upstash Redis（無料。Render の無料プランのままでOK・おすすめ）**
1. https://upstash.com でアカウントを作り、**Redis データベース**を1つ作る（Region は Render と近い所。Free プランでOK）。
2. データベースの画面の **REST API** の `UPSTASH_REDIS_REST_URL` と `UPSTASH_REDIS_REST_TOKEN` をコピーする。
3. Render の Web Service → **Environment** に、この2つを同じ名前で追加して、保存（自動で再デプロイされます）。
4. `https://astral-trade-server.onrender.com/health` を開いて、`"durable":true,"storage":"redis"` になっていれば完了です。

**B. Render の Persistent Disk（有料）**
Disk を `/data` にマウントして、環境変数 `DATA_DIR=/data` を設定します。

## うまくいかないときの確認表（上から順に）

| 症状 | 確認すること |
|---|---|
| MODが「サーバーに接続中…」のまま | ① ブラウザで `https://astral-trade-server.onrender.com/health` を開く。`{"ok":true,...}` が出なければ Render 側の問題（下の②③）。出るなら MOD 側（`latest.log` の `[CaptureMob/Trade]` を見る） |
| ② `/health` が開けない・Build 失敗 | Render の **Root Directory** が `package.json` のあるフォルダ（例: `tools/trade-relay`）になっているか。Build Command は `npm install`、Start Command は `node server.js` |
| ③ Deploy は成功したのに落ちる | Render の **Logs** を見る。`trade relay listening on :xxxx` が出ているか。ポートは Render が `PORT` を渡すので、自分で決めない |
| 初回だけ時間がかかる | 無料プランのスリープ明け（30秒〜1分）。MOD が自動で待って再試行する |
| マッチングしない（合言葉・ランダム） | 同じアカウント・同じUUID・同じLAN・同じIPからでもマッチします（IPでは判定しません）。つながっていない可能性が高いので、上の `/health` と Render の Logs の `hello:` を確認 |
| マジカル交換の「預ける」が押せない | `/health` の `"durable"` が `true` か。`false` なら保存先（Upstash）が未設定。MODの下部にもその旨が出る |
| 個体が灰色で選べない | ツールチップの理由を見る。**クリエイティブ・コマンド・スポーンエッグで出した個体は、創造主が出したもの以外は交換できません**（テストは、野生で捕まえた個体で） |
| Render のログに `hello:` が出ない | MODの接続先URLが違う（`TradeConst.java` の `DEFAULT_RELAY_URL`）。`wss://…/ws` で終わっているか |

Render の **Logs** には、接続（`hello:`）・マッチ（`matched(...)`）・マジカル交換の預かり／成立（`magic deposit` / `magic matched`）が出ます。

## Prism Launcher のサブ垢・同じLAN・同じIPで使う

- **サブ垢（別アカウント／オフラインアカウント）でも交換できます。** 本人確認ができない（オフライン）アカウントは「⚠未確認」と表示されるだけで、交換はできます。
  ただし創造主の特典は、本人確認済みの創造主から受け取ったときだけです。
- **同じアカウント（同じUUID）の2台でも、同じLAN・同じIPからでも**マッチします。中継サーバーは、IPアドレスでは判定しません。
- 接続先を変えたいとき（Prism の各インスタンスごとに別にしたいとき・LANの中だけで使いたいとき）は、インスタンスの `config/capturemob-trade.properties`（初回起動で自動作成）に `relay=…` を書きます（JVM引数の指定は不要）。
- **インターネットが無い同じLANの中だけ**で使うなら、LANの中の1台で `npm install && node server.js` を動かして、全員の設定ファイルに `relay=ws://その1台のIP:8080/ws` を書きます。この場合、マジカル交換の保存先（Upstash）は要りません。

## 2. 仕組み（すり替え・増殖の防止）

- 提示が1体でも変わると、**双方のロックと最終承認がすぐ取り消され**、2秒の安全クールタイムが入ります（サーバーが強制）。
- 両者がロックしてから **3秒のカウントダウン**が終わるまで、最終決定は受け付けません。
- 両者が最終決定すると、2段階で実行します。
  1. `prepare`: それぞれのMODが、自分のサーバーで「出す個体」をボックスから**預かり**へ移す（所有者を検証して削除。増殖防止）。
  2. 両方の預かりが成功したら `finish`: 預かった内容（色違いの色・個体メモリーを含む）を相手へ渡し、各自が相手の個体を受け取る。
  失敗・切断のときは `abort` で預かりを箱へ戻します。切断後に再接続すると、結果を問い合わせて自動で解決します。
- **本人確認**: 接続のたびに、MOD が Mojang のセッションサーバーへ「このnonceで参加した」と申告し、このサーバーが `hasJoined` で検証します。
  確認できた人は「✔本人確認済み」になり、創造主（開発者）との交換の特典は、**本人確認済みの創造主**からのときだけ発動します。

## 3. 既知の限界

- 受け取る個体のNBTは、相手のMODが作ったものを信用しています（交換前に型・サイズ・クリエ由来の印は確認しますが、改造クライアントによる偽造は完全には防げません）。
  「個体の親トレーナーが創造主」の判定も、NBTの内容を信用しています。
- 中継サーバーは個体のデータを一時的に保持します（マジカル交換の待機中は `DATA_DIR` に保存）。
- 公開サーバーとして運用する場合は、利用規約・個人情報（プレイヤー名・UUID・国コード）の扱いを用意してください。

## 4. ローカルで試す

```
npm install
node server.js          # http://localhost:8080 、WebSocket は ws://localhost:8080/ws
```
MOD 側は `-Dcapturemob.relay=ws://localhost:8080/ws` で接続できます。
