# open-message 文档 / Docs

中文与英文**同级目录**：

| 语言 | 入口 |
|---|---|
| **中文** | [zh/README.md](./zh/README.md) |
| **English** | [en/README.md](./en/README.md) |

```text
docs/
  README.md          # 本页：语言选择与组织约定
  zh/                # 中文（权威）
    develop/ test/ usage/
  en/                # English（镜像）
    develop/ test/ usage/
```

两类语言下各自再分：`develop/`（开发）、`test/`（测试）、`usage/`（使用）。文件名中的数字只是历史标签，不是阅读顺序。

| 规则 | 说明 |
|---|---|
| 权威 | 中文 `docs/zh/` |
| 镜像 | `docs/en/` 相同相对路径 |
| 冲突 | 以中文为准 |
| 同步 | 改中文尽量同 PR 改英文 |

改文检查：落在 `zh`/`en` 对称路径 → 再落入 `develop`/`test`/`usage` → 语言切换链接指向对方同级路径 → 过程产物不要进 `docs/`（见 `.gitignore`）。
