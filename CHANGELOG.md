# Changelog

## [1.3.0](https://github.com/UniPro-tech/DiscordAnalyzeBot/compare/v1.2.1...v1.3.0) (2026-12-14)


### Features

* release-please で uv.lock を自動更新 ([bac3fd6](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/bac3fd60b2e73345de2ebc9d055cae532566505c))


### Bug Fixes

* remove --locked ([#53](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/53)) ([d008bdb](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/d008bdb6c5a815222db9186958a4034937624035))
* Remove unused --locked option from uv sync command ([c39ae30](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/c39ae3076237031233b321bf5988fba2b1e7928f))

## [1.2.1](https://github.com/UniPro-tech/DiscordAnalyzeBot/compare/v1.2.0...v1.2.1) (2026-12-14)


### Bug Fixes

* release-please から Docker ビルドを明示起動 ([f3b22c6](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/f3b22c65824b0531c215e9b6ea18df76c6691f63))
* release-please を GitHub App トークンで実行 ([143d010](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/143d010b98401c1b7aa929de2f9ae95d320eb6d7))

## [1.2.0](https://github.com/UniPro-tech/DiscordAnalyzeBot/compare/v1.1.0...v1.2.0) (2026-12-14)


### Features

* Aboutコグを追加し、Botの情報を埋め込みメッセージで表示 ([74a6bb5](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/74a6bb554105743de9431933ba85974676661b8d))
* analyze-bot-siteのKubernetesリソースを追加 ([65f99dd](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/65f99dd565ba1d6ff3863d412c8b2e2e7e1c3649))
* analyze-botのDockerイメージを0.3.0に更新 ([c5ffe20](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/c5ffe208bc5330a4d1a2786e4773f284e9d0ddd0))
* ArgoCD設定ファイルとKubernetesリソースを追加 ([1a5ec00](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/1a5ec0044c327a508882fd3a81224b7f4bef1425))
* Dockerビルドとプッシュのワークフローを追加 ([e5206cc](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e5206cc3f6b54e6c7d531cc5d29c9bc9989ec7dc))
* EmbedHelperクラスを追加し、コマンドの応答に埋め込みメッセージを使用 ([9dfdf21](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/9dfdf2151c10a09b9c74e4de5f5a75526b2fc52f))
* kustomization.yamlにhpリソースを追加 ([e4f25d3](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e4f25d3c9463a20d98a6f24c34696bd72b714a50))
* release-please をセットアップ ([6977a68](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/6977a68e4f88948d254ade721fc55a9dcdeaa83a))
* オプトアウト機能を追加 ([0c68d9c](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/0c68d9caff4c2f8acc45bcd1ee2ead516ed1355c))
* ギルド参加時にオーナーにウェルカムメッセージを送信する機能を追加 ([60d25c9](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/60d25c99e1a9f3f923af0057267c3f89b1c19bb6))
* グラフ機能を追加 ([#19](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/19)) ([22da7a7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/22da7a768a49090280fd5928a28d01e4989d5eab))
* グラフ表示コマンドを追加し、統計処理を改善 ([7e00ece](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/7e00ecee6ac54f9d090e0ec0772bcba1ee984296))
* チャンネル単位のオプトアウト機能を追加し、インデックス設定を更新 ([e7125aa](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e7125aac207a3e258f8d9797273c2fed1233efc2))
* ワードクラウドコマンドにスケジュール機能を追加し、定期的な送信を設定 ([aa03a7f](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/aa03a7fe03d287073ef245396e1c241df98d8fe5))
* ワードクラウドコマンドにチャンネルとロールのフィルタを追加 ([bfbe2d7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/bfbe2d74ed52f9560cbc0cb8a89e9d9658c0acb4))
* ワードクラウドコマンドをグループ化し、画像ファイルを添付して送信 ([56761f4](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/56761f4492ba8593c3b3e6896db52d779cf467d5))
* ワードクラウド生成時に装飾を外し削除されたメッセージを除外 ([#3](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/3)) ([200c60b](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/200c60bf2a6cb7e87da45692b884b1ab5f3b90c4))
* 投稿数推移グラフ生成コマンドにサーバーID引数を追加 ([eb01a9a](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/eb01a9afa7c4d4a732024206869035fee9b021ff))
* 投稿数推移グラフ生成コマンドを追加し、グラフリクエスト処理を改善 ([b3b5901](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b3b5901c65d49023ddedd1db765f46f05789f660))
* 新規作成 .dockerignore ファイルを追加し、Dockerビルドの最適化を図る ([acaf857](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/acaf8573f0f8091f89df1c8f010fe6040944bfbf))


### Bug Fixes

* commands.commandに ([#37](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/37)) ([071b512](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/071b512f56ab77ecaf1d767fd63c0eccb17ebc3d))
* DM送信エラーハンドリングのコードをリファクタリング ([da752c0](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/da752c0c829e045f8548b24e9b05cb9d2b7b88db))
* embedの著者情報設定を改善 ([#2](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/2)) ([16b026c](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/16b026cfcbc03b304dd0451e987e5930cf26633b))
* MONGODB_DSNにauthSourceパラメータを追加 ([e7e77f8](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e7e77f8b78f115630a1f414c36ab849fb4d3893f))
* on_message関数の不要な空行を削除 ([ee29f02](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/ee29f0204207a0a10b5a1d0fdb04a2dc4c9739ad))
* TTLインデックスを追加して30日後に自動削除を設定 ([295ccec](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/295ccec612a7a383517ca921d5a103e6a273a460))
* グラフリクエストにサーバー情報を追加 ([68a0a00](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/68a0a00e97c74049fba77dc5e0a5c1449852fd73))
* サーバーIDをメッセージ数の表示に追加 ([b49b307](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b49b30716d66b97b8570a7b36473f18bfeaac2d7))
* チャンネル管理権限チェックの条件式のフォーマットを修正 ([bee8ba5](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/bee8ba5a685e6f70caa23f6240783859418c130f))
* どう考えてもキャッシュに良くない ([7d90e57](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/7d90e57539e5390b4c8980d7db2a5e209d6485fb))
* バージョン番号を0.3.3に更新 ([b4a381f](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b4a381fff41ca9ca88010a158d594d5d1ada4a63))
* ファイルの送信方法を修正 ([ef41b7b](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/ef41b7b05e78c9f9c179e6aa7764a7cf803f0679))
* ワードクラウドコマンドに期間とユーザーのフィルタを追加 ([3c6c069](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/3c6c069ae67ad2b61869ee5eee70a6bfdd28dc17))
* ワードクラウドコマンドに管理者権限を追加 ([3e4b69a](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/3e4b69aacfb6a23d11b55ba1d2bcba180c263039))
* 修正されたインデックス作成の誤りを修正 ([8b44f10](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/8b44f10eeb3a249d7e4fedc974a19f712c5bdcf0))
* 引数名を明示的に指定して投稿数推移グラフリクエスト処理を改善 ([06b8bae](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/06b8baedd07d6e4c7f5df86d9e822d1b47c41070))
* 統計情報コグがロードされていない場合のエラーハンドリングを追加 ([94ea4f7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/94ea4f7502e88d57d33c6fe7bc9dd2b58249637e))
* 統計情報の表示形式を改善し、導入サーバーのデータを含める ([2cae259](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/2cae259060b124aba564fc468ad3794882ccd8b1))


### Documentation

* README.mdを新規作成し、使い方やライセンス情報を追加 ([91c2820](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/91c282062d48c4677f86acab07d14a7e96faea58))
* 利用規約へのリンクをプライバシーに関する注意点に追加 ([c9376b7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/c9376b7d248ffda931a1f5ae6eeeb2ef86e5c447))

## [1.1.0](https://github.com/UniPro-tech/DiscordAnalyzeBot/compare/analyze-bot-v1.0.0...analyze-bot-v1.1.0) (2026-12-14)


### Features

* Aboutコグを追加し、Botの情報を埋め込みメッセージで表示 ([74a6bb5](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/74a6bb554105743de9431933ba85974676661b8d))
* analyze-bot-siteのKubernetesリソースを追加 ([65f99dd](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/65f99dd565ba1d6ff3863d412c8b2e2e7e1c3649))
* analyze-botのDockerイメージを0.3.0に更新 ([c5ffe20](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/c5ffe208bc5330a4d1a2786e4773f284e9d0ddd0))
* ArgoCD設定ファイルとKubernetesリソースを追加 ([1a5ec00](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/1a5ec0044c327a508882fd3a81224b7f4bef1425))
* Dockerビルドとプッシュのワークフローを追加 ([e5206cc](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e5206cc3f6b54e6c7d531cc5d29c9bc9989ec7dc))
* EmbedHelperクラスを追加し、コマンドの応答に埋め込みメッセージを使用 ([9dfdf21](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/9dfdf2151c10a09b9c74e4de5f5a75526b2fc52f))
* kustomization.yamlにhpリソースを追加 ([e4f25d3](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e4f25d3c9463a20d98a6f24c34696bd72b714a50))
* release-please をセットアップ ([6977a68](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/6977a68e4f88948d254ade721fc55a9dcdeaa83a))
* オプトアウト機能を追加 ([0c68d9c](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/0c68d9caff4c2f8acc45bcd1ee2ead516ed1355c))
* ギルド参加時にオーナーにウェルカムメッセージを送信する機能を追加 ([60d25c9](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/60d25c99e1a9f3f923af0057267c3f89b1c19bb6))
* グラフ機能を追加 ([#19](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/19)) ([22da7a7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/22da7a768a49090280fd5928a28d01e4989d5eab))
* グラフ表示コマンドを追加し、統計処理を改善 ([7e00ece](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/7e00ecee6ac54f9d090e0ec0772bcba1ee984296))
* チャンネル単位のオプトアウト機能を追加し、インデックス設定を更新 ([e7125aa](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e7125aac207a3e258f8d9797273c2fed1233efc2))
* ワードクラウドコマンドにスケジュール機能を追加し、定期的な送信を設定 ([aa03a7f](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/aa03a7fe03d287073ef245396e1c241df98d8fe5))
* ワードクラウドコマンドにチャンネルとロールのフィルタを追加 ([bfbe2d7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/bfbe2d74ed52f9560cbc0cb8a89e9d9658c0acb4))
* ワードクラウドコマンドをグループ化し、画像ファイルを添付して送信 ([56761f4](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/56761f4492ba8593c3b3e6896db52d779cf467d5))
* ワードクラウド生成時に装飾を外し削除されたメッセージを除外 ([#3](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/3)) ([200c60b](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/200c60bf2a6cb7e87da45692b884b1ab5f3b90c4))
* 投稿数推移グラフ生成コマンドにサーバーID引数を追加 ([eb01a9a](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/eb01a9afa7c4d4a732024206869035fee9b021ff))
* 投稿数推移グラフ生成コマンドを追加し、グラフリクエスト処理を改善 ([b3b5901](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b3b5901c65d49023ddedd1db765f46f05789f660))
* 新規作成 .dockerignore ファイルを追加し、Dockerビルドの最適化を図る ([acaf857](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/acaf8573f0f8091f89df1c8f010fe6040944bfbf))


### Bug Fixes

* commands.commandに ([#37](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/37)) ([071b512](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/071b512f56ab77ecaf1d767fd63c0eccb17ebc3d))
* DM送信エラーハンドリングのコードをリファクタリング ([da752c0](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/da752c0c829e045f8548b24e9b05cb9d2b7b88db))
* embedの著者情報設定を改善 ([#2](https://github.com/UniPro-tech/DiscordAnalyzeBot/issues/2)) ([16b026c](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/16b026cfcbc03b304dd0451e987e5930cf26633b))
* MONGODB_DSNにauthSourceパラメータを追加 ([e7e77f8](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/e7e77f8b78f115630a1f414c36ab849fb4d3893f))
* on_message関数の不要な空行を削除 ([ee29f02](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/ee29f0204207a0a10b5a1d0fdb04a2dc4c9739ad))
* TTLインデックスを追加して30日後に自動削除を設定 ([295ccec](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/295ccec612a7a383517ca921d5a103e6a273a460))
* グラフリクエストにサーバー情報を追加 ([68a0a00](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/68a0a00e97c74049fba77dc5e0a5c1449852fd73))
* サーバーIDをメッセージ数の表示に追加 ([b49b307](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b49b30716d66b97b8570a7b36473f18bfeaac2d7))
* チャンネル管理権限チェックの条件式のフォーマットを修正 ([bee8ba5](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/bee8ba5a685e6f70caa23f6240783859418c130f))
* どう考えてもキャッシュに良くない ([7d90e57](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/7d90e57539e5390b4c8980d7db2a5e209d6485fb))
* バージョン番号を0.3.3に更新 ([b4a381f](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/b4a381fff41ca9ca88010a158d594d5d1ada4a63))
* ファイルの送信方法を修正 ([ef41b7b](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/ef41b7b05e78c9f9c179e6aa7764a7cf803f0679))
* ワードクラウドコマンドに期間とユーザーのフィルタを追加 ([3c6c069](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/3c6c069ae67ad2b61869ee5eee70a6bfdd28dc17))
* ワードクラウドコマンドに管理者権限を追加 ([3e4b69a](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/3e4b69aacfb6a23d11b55ba1d2bcba180c263039))
* 修正されたインデックス作成の誤りを修正 ([8b44f10](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/8b44f10eeb3a249d7e4fedc974a19f712c5bdcf0))
* 引数名を明示的に指定して投稿数推移グラフリクエスト処理を改善 ([06b8bae](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/06b8baedd07d6e4c7f5df86d9e822d1b47c41070))
* 統計情報コグがロードされていない場合のエラーハンドリングを追加 ([94ea4f7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/94ea4f7502e88d57d33c6fe7bc9dd2b58249637e))
* 統計情報の表示形式を改善し、導入サーバーのデータを含める ([2cae259](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/2cae259060b124aba564fc468ad3794882ccd8b1))


### Documentation

* README.mdを新規作成し、使い方やライセンス情報を追加 ([91c2820](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/91c282062d48c4677f86acab07d14a7e96faea58))
* 利用規約へのリンクをプライバシーに関する注意点に追加 ([c9376b7](https://github.com/UniPro-tech/DiscordAnalyzeBot/commit/c9376b7d248ffda931a1f5ae6eeeb2ef86e5c447))
