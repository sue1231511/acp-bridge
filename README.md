# acp-bridge

把官方原版 `agy acp`（Antigravity CLI）包装成 OpenAI 兼容接口（`/v1/models`、`/v1/chat/completions`），给 wang-guan 的私聊渠道当一根柴。只用 Python 标准库。

- 流式输出、思考内容转成 `reasoning_content`、用量回传
- 图片：data: 链接和 http(s) 链接
- 工具：把工具清单写进提示，模型按 `<tool_call>{...}</tool_call>` 写，这边翻译成标准 `tool_calls`
- 每个模型提前备好一个会话，来消息直接用

## 更新

服务器上运行：

```bash
acp-update
```

第一次安装这个命令：

```bash
curl -fsSL https://raw.githubusercontent.com/sue1231511/acp-bridge/main/update.sh -o /usr/local/bin/acp-update && chmod +x /usr/local/bin/acp-update
```

配置在 `/root/acp-bridge/bridge.env`（不在仓库里），服务是 `acp-bridge.service`。
