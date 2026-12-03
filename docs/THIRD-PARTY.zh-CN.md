# 来源与许可

这个仓库是 2026-12-03 的私有源码审阅快照。历史源码、当前插件及开发工具各自的职责见架构说明。

| 路径 | 来源和用途 |
| --- | --- |
| `plugins/astrbot_plugin_powercontext_kb/` | 茳风项目的资料检索、长视频、Q7 和 PowerContext 知识库适配实现。示例 Schema 的生产 Scope 默认值已清空。 |
| `integrations/private-companion.patch` | 相对 `menglimi/astrbot_plugin_private_companion` v7.1.14 的本地 Python 运行代码改动，个人角色 ID 换为示例。AGPL-3.0 许可证在上游之后的版本加上。 |
| `integrations/memory-companion.patch` | 相对 `menglimi/astrbot_plugin_memory_companion` v1.10.5 的本地 Python 运行代码改动。MIT 许可证在上游之后的提交加上。 |
| `legacy/astrbot_plugin_simple_long_memory/` | 基于 `piexian/astrbot_plugin_simple_long_memory` v0.6.2 的历史相容性源码，AGPL-3.0。审阅副本把两处绑定个人账号的管理判断改为宿主管理权限判断。 |
| `tools/qq-bridge/` | 项目开发用 OneBot v11 / DeepSeek Harness 桥接及测试。示例配置默认关闭消息派发，测试账号为虚构编号，测试夹具放在临时目录以避免 Windows 命令脚本读取中文项目路径出错。 |

补丁与原始基线的提交 ID 见 `integrations/upstream-baselines.json`。需要逐行审阅时，可以在独立的上游 checkout 中用 `git apply --unidiff-zero --ignore-space-change --check <补丁路径>` 检查，再按该基线查看本地改动。历史长期记忆代码随附其 AGPL-3.0 许可证。

- [私人陪伴上游 v7.1.14](https://github.com/menglimi/astrbot_plugin_private_companion/tree/v7.1.14)
- [记忆插件上游 v1.10.5](https://github.com/menglimi/astrbot_plugin_memory_companion/tree/v1.10.5)
- [简单长期记忆上游](https://github.com/piexian/astrbot_plugin_simple_long_memory)
- [AstrBot 宿主](https://github.com/AstrBotDevs/AstrBot)

包内不含本机运行配置、聊天和用户数据库、登录浏览器目录、模型权重或运行程序。实际部署仍需准备对应版本的宿主、运行依赖和全新的本机示例配置。
