# 茳风架构与数据流

## 1. 运行拓扑

```mermaid
flowchart LR
    QQ[QQ 私聊] <--> OB[SnowLuma / OneBot v11]
    OB <--> A[AstrBot 核心流水线]
    A --> C[私人陪伴插件]
    C --> M[聊天记忆插件与原生记忆]
    A --> K[茳风公开资料插件]
    K --> S[平台读取 / 本机媒体取证]
    K --> W[PowerContext 正式知识库]
    Q[Q7 本机调度] --> K
```

部署版本为 AstrBot 4.29.4。OneBot 转交用户消息，AstrBot 管理会话与模型工具调用。私人陪伴插件负责回复时序和角色行为。公开资料插件只在已配置的主人 QQ 私聊开放工具。独立的 Node.js QQ—DSH 桥接供开发和实测使用。

## 2. QQ 私聊与两条记忆链

1. 私人陪伴上游的 `main.py` 进入私聊路由，把正常 AI 回复交给 AstrBot 核心，围绕核心交付处理消息合并、短句接续、观察和便于在 QQ 阅读的分段。项目改动见 `integrations/private-companion.patch`。
2. `astrbot_host/private_reply_followup.py`、`core_reply_context.py` 和 `core_reply_turn_gate.py` 是审阅接续、上下文和工具轮交付的入口。原生记忆写入、更正和遗忘由陪伴端资源路由参与处理。
3. 记忆插件上游的 `main.py` 与 `core/service.py` 是聊天记忆检索和陪伴桥接入口。具体能否注入或召回由会话和有效配置约束。项目改动见 `integrations/memory-companion.patch`。
4. 公开事实查 `pc_kb_search`，经 `astrbot_plugin_powercontext_kb/powercontext_kb.py` 查询指定 Scope。用户记忆的真实 QQ 生命周期和公开知识／个人记忆分流有各自的验收回执。

## 3. B 站长片与短追问

| 阶段 | 实现 |
| --- | --- |
| 输入与身份 | `main.py` 识别原链接、整片意图和短追问。`platform_sources.py` 解析 BV、分 P、CID 与长度，处理官方快照及画面轨。缓存键为 `BVID + P + CID`。 |
| 素材获取 | `bilibili_evidence.py` 管理缓存与原片素材获取。短片读原片，普通长片用音轨和官方快照，20 分钟以上的整片路径使用校验过的分块画面轨。官方密集快照作为降级来源，画面和字幕覆盖不足会进入缺口状态。 |
| 旁白与字幕 | 音轨通过本地 FFmpeg 和 SenseVoice 转写，下载失败时复用本机 VideoLens 取音方案。字幕来自画内采样和 Windows OCR，保留实际时标。 |
| 20–30 分钟整片 | `q7_learning.py` 将 20 分钟以上的全片划成六段，各段前后半分开读，复核引用帧，单独从最后的旁白和画面提取作者收尾。模型输出的证据时标必须能落到素材时间轴。 |
| 缓存续问 | 之后的短问复用同一分 P 的已验证素材。如果追问在上一轮取材中并入，`main.py` 在当前工具返回前重新读相应片段并连接片尾判断。此处使用 AstrBot 4.29.4 的活动运行器接口。 |
| 交付 | 私聊整片结果按六段及作者收尾组织。正式回复回调保留这份分析，同时对齐会话保存内容。 |

整片上限为 30:00。实际 29:39 样本有 89 段转写、445 个画内字幕采样点和 48 帧代表画面。字幕与画面数字反映时间轴采样。最新 30 分钟路径的真实 QQ 收发仍待验收。

## 4. Q7 自主学习与入库

`q7_schedule.py` 注册北京时间 03:40 后台任务，并通过日期和已完成回执处理开机补跑与当日防重复。`q7_learning.py` 负责自主选题、搜索正文和视频、核对覆盖范围和证据、判断可复用性。通过筛选后，`powercontext_kb.py` 在指定 Scope 写入带来源的笔记、查询导入状态，并按文档修订与内容摘要处理重复写入。

Q7 当前的 B 站视频证据口径是带时标的画面。私聊中的长视频音轨与整片解释走另一条调用路径。证据不足或没有新知识时，Q7 可以只保留本轮运行记录。

## 5. 平台及本机依赖

- **V2EX 与知乎**分别使用官方 API 和 Jina Reader。返回值保留正文、分页或评论的读取边界。
- **小红书与抖音**由 `socai_sources.py` 调用独立 Chrome 配置，核对返回的原作品 ID，并报告登录、人工验证与取材失败。抖音通过的样本验到了画面，小红书正文仍待通。
- **模型**使用已有配置里的 DeepSeek Flash。SenseVoice、Windows OCR、FFmpeg 和 VideoLens 都是本机媒体链的依赖。模型密钥、登录配置和运行数据由部署者提供。
- **正式知识库**使用本地 PowerContext HTTP 接口，Scope 需要显式配置。代码会检查检索返回 Scope，写入前检查预期修订。

## 6. 先审这些位置

| 审阅主题 | 建议读的文件 |
| --- | --- |
| 取材路由、身份、追问合并、回信 | `plugins/astrbot_plugin_powercontext_kb/main.py` |
| 平台 URL 校验、视频分块校验 | `plugins/astrbot_plugin_powercontext_kb/platform_sources.py` |
| 媒体缓存、OCR 和完整音轨 | `plugins/astrbot_plugin_powercontext_kb/bilibili_evidence.py` |
| 视频分段与结论、Q7 证据筛选 | `plugins/astrbot_plugin_powercontext_kb/q7_learning.py` |
| 漏跑与重复运行、知识库数据边界 | `q7_schedule.py` 和 `powercontext_kb.py` |
| 聊天记忆桥及上下文 | `integrations/` 下的补丁与对应上游基线。先读两个上游插件的 `main.py`，再按调用进入子模块 |

本包用运行快照支持代码评审。针对性能、QQ 真实收发和平台普适性，请以各案例的验收说明作为范围依据。
