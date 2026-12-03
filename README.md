# 茳风 QQ 助手 · 架构审阅包

茳风是一个本机 AstrBot QQ 助手。它在现有陪伴和聊天记忆插件上接入公开网页与视频取材、B 站整片讲解，以及定时选题和写库的 Q7 自主学习。两条数据链分开，个人对话留在聊天记忆，筛选后的公开事实进入指定 PowerContext 知识库。

快照日期为 2026-12-03。这里保存代码审阅所需的本机运行实现、依赖基线与本地改动，以及脱敏验收摘要。项目使用 Windows 版 AstrBot 4.29.4。实际 QQ、浏览器登录和模型连接由使用者在本机配置。

## 从这里读

| 文件 | 用途 |
| --- | --- |
| [架构与数据流](docs/ARCHITECTURE.zh-CN.md) | 系统边界、三个关键调用链和逐模块源码入口 |
| [Gemini 审阅任务](docs/GEMINI-REVIEW.zh-CN.md) | 审阅范围、要核查的技术问题和期望输出 |
| [提审清单](docs/ACCEPTANCE.zh-CN.md) | 已做出的能力、验证方式与状态边界 |
| [XMind 架构图](docs/jiangfeng-architecture-review-20261203.xmind) | 六张工作表覆盖全局、QQ、视频、Q7、外部资料和核验 |
| [来源与许可](docs/THIRD-PARTY.zh-CN.md) | 自研代码、上游依赖、历史模块和配置边界 |

## 代码地图

- `plugins/astrbot_plugin_powercontext_kb/` 是茳风自研的平台读取、视频证据和正式知识库插件，版本 1.2.0。
- `integrations/private-companion.patch` 是「我会永远陪着你」7.1.14 的本机改动，涉及 QQ 私聊回复、对话上下文和主动陪伴。
- `integrations/memory-companion.patch` 是「我会牢牢记住你」1.10.5 的本机改动，涉及聊天记忆桥接。两份补丁对应的公开上游仓库、基线提交和变更文件见 [基线清单](integrations/upstream-baselines.json)。
- `tools/qq-bridge/` 收录可独立运行的 OneBot–DeepSeek Harness 桥接源码和测试，供开发和验收参考。日常茳风回复由 AstrBot 处理。
- `legacy/astrbot_plugin_simple_long_memory/` 记录历史长期记忆实现，便于理解旧数据归属和迁移来源。
- `checks/` 收录 Q7 候选回退、正文范围、漏跑补跑与防重复的回归入口。

## 本地验证入口

QQ 桥接的独立测试要求 Node.js 22 或以上，可从仓库根运行 `npm --prefix tools/qq-bridge test`。真实 QQ 接入需要本地 OneBot 及授权账号，示例配置默认留空并关闭消息派发。

`q7_regression` 和 `test_q7_schedule` 通过 Python 模块入口运行。将 `plugins/`、`checks/` 和本地 AstrBot 4.29.4 的 Python 包目录加入 `PYTHONPATH`，再运行 `python -m q7_regression` 和 `python -m test_q7_schedule`。真实媒体验证另需本机 FFmpeg、Windows 中文 OCR、SenseVoice 和配置好的多模态模型。正式知识库另需本地 PowerContext 与独立 Scope。
