# OhMyCine Server — 后端设计文档

## 1. 概述

### 云端空目录清理（2026-09）

媒体库配置 `cloud_empty_cleanup_enabled` 默认关闭，更新请求省略字段时保留原值。
当前仅支持具备目录读取及回收能力的 115 连接，不要求配置本地 STRM 输出目录或 signed 302。
删除事件发布时固定受影响文件的已发布目录关系，仅在原媒体产物任务中自下而上检查这些目录。
完整成功读取确认真正为空才移入网盘回收站；媒体库根目录永不处理，绝不退化为永久删除。
当前没有云端附属文件的系统归属证明，因此任何 NFO、海报、字幕或用户文件都会保留目录。
存在下载/入库任务时跳过本次可选清理，不占住后续入库；凭据失效与限流复用连接的既有处理策略。
每次回收前保存独立恢复记录，丢失响应后在同一任务按原目录 ID 确认结果；未确认记录不得清除历史。
任务取消或被替代且原文件操作已全部退出时，可选目录清理的未确认意图记为 `abandoned` 并保留，
不声称回收成功，也不再访问网盘。数据库版本迁移 111 增加开关及恢复记录表。

OhMyCine Server 是一个**以媒体流水线为核心**的自托管后端，负责：
- **发现** — 聚合 PT/BT 站点搜索，自动匹配元数据
- **下载** — 管理qBittorrent/Transmission下载任务
- **转移** — 下载完成后自动转移到分类目录（本地/网盘）
- **入库** — 自动生成STRM文件，通知Emby/Jellyfin刷新媒体库
- **追更** — 定时追踪剧集更新，自动下载缺少的集数
- **代理** — 302直连播放，零带宽消耗

**核心设计理念**：设置好媒体分类 → 发现页选择视频下载/追更 → 程序自动下载 → 自动转移到指定目录 → 自动通知媒体服务器刷新 → Player客户端展示新媒体。

### 1.1 当前实现状态（2026-08）

发现阶段现已同时上线推荐与内建 PT/BT 站点纵向切片。推荐页使用统一 provider DTO，首版提供 TMDB 趋势/上映/高分栏目和豆瓣热门/TOP250，按 provider/栏目缓存 24 小时并允许 7 天旧快照降级；首次或手动刷新最多四栏目并发，单个来源失败不拖垮其它栏目。PTTime、SewerPT 与 PandaPT 通过版本化 `pkg/site` adapter 和共享 NexusPHP 引擎接入登录态检测、分页搜索、结果解析和受控种子获取；管理员保存的 Cookie/passkey 使用站点 ID 与类型绑定的 AES-GCM purpose 加密，候选编辑只有在连接测试成功后才以 revision CAS 原子替换，纯停用操作则无需再次向故障站点发送凭据。公开 BT 适配器随 Server 内建，但只有管理员输入受支持的 HTTPS 官网、经 `/api/v1/sites/resolve` 精确识别并测试保存后才创建和访问；未配置站点不展示、不探测、不搜索。首批覆盖 Nyaa、AnimeTosho、Tokyo Toshokan、Mikan、AniDex、动漫花园、ACG.RIP、YTS、EZTV、1337x、The Pirate Bay、EXT.to 与 LimeTorrents，并保留通用 Torznab 连接 Jackett/Prowlarr。Server 拒绝 userinfo、query、fragment、非根路径、异常端口、相似域和伪造子域，创建时重新解析官网而不信任浏览器提交的 kind。多站搜索执行每站限速和四站有界并发，通过 SSE 按站渐进输出并保留普通 JSON 降级接口；站点卡片可进入固定 `site_id` 的单站搜索，搜索、重试、分页、识别和入库均不会静默回退全站聚合。浏览器只得到绑定当前用户、站点和 torrent 身份的 15 分钟 256-bit 不透明令牌。下载确认会原子 reserve 令牌、在失败时于原到期时间内恢复、成功后单次销毁，再由 Server 将受控 `.torrent` 或规范 magnet 交给既有 `DownloadService`，继续走统一媒体库排序/选择、分类、整理和入库流水线。参考 MoviePilot 的是推荐与搜索分层、按站渐进结果和统一下载闭环；实现不复制其 GPL 代码、选择器、内置密钥、签名或凭据。

发现搜索现已采用与 MoviePilot v3 产品流一致、但按 OhMyCine 安全边界独立实现的两层入口：探索页与 `Ctrl/⌘ K` 全局搜索默认通过 `GET /api/v1/discovery/media-search` 先用关键词搜索 TMDB 电影/剧集海报，推荐、海报搜索、相关作品和类似作品都以 `media_type + tmdb_id` 进入同一详情页；原始 PT/BT 标题和 TMDB ID 搜索作为“直接搜索”入口继续保留。详情页发起资源搜索时，Server 会重新读取 TMDB 身份，按本地化名、中文地区别名、原名、英文名和其它翻译构建有序、去重且有硬上限的名称集合，再通过 `/api/v1/discovery/media/{mediaType}/{tmdbID}/torrent-search*` 复用现有站点并发、限速、识别和 opaque claim 边界进行聚合；同站同一真实 torrent 身份跨名称只返回一次，浏览器只看到命中名称和安全资源字段。`/coverage` 同时要求 `discovery.read` 与 `media_libraries.read`，仅聚合启用且可读媒体库的可信 catalog 事实：电影返回 `present|missing|unknown`，剧集按 TMDB 默认季序显示逐季逐集的 `present|missing|future|unknown`，跨库重复只算一个逻辑集，Season 0 可见但不计普通缺集；扫描事实不完整时只承认 catalog 已能证明的 `present`，其余缺口与缺少播出日期、TMDB 季读取不完整的集均保守为 `unknown`。同一覆盖率服务已作为自动追更的权威只读事实，只有明确已播且为 `missing` 的剧集才会进入自动搜索。

多站搜索现在由 Server 生命周期级共享协调器执行受控并行，而不是逐站串行或为每次请求无限创建 goroutine。普通标题与 TMDB 多语言搜索共用每站独立超时、全局并发上限、站点限速、取消和稳定排序；SSE 按 `media/progress/site/done/error` 渐进输出完整计数快照和单站结果，单站失败不影响其它站点，JSON 降级接口复用同一最终投影。以 `owner + media_type + tmdb_id` 为身份的 Acquisition 聚合持久记录订阅、下载、整理、入库和失败阶段，并由 Download/Transfer/Follow 状态幂等推进；Player 与 Server Web 读取同一安全投影，冻结下载器、目标库和分类选项，重试不会采用新的默认值。

可配置周期工作已收敛为统一五段 Cron 调度器：定义保存 IANA 时区、misfire、重叠、重试和最大运行时间，执行只向持久任务队列投递现有领域 Job。自动追更、媒体库增量复核、CookieCloud、115 回收站、目录诊断/可选修复和 STRM 增量一致性检查使用统一定义；生活事件、文件/provider 监听补偿、下载器轮询、队列/上传心跳仍是常驻运行循环。媒体库在首次启用或来源替换后执行完整基线；本地首次初始化先挂接 watcher 再扫描，之后按积压事件处理变化。已有本地库重挂监听或收到 watcher 错误/溢出时，通过现有全量入口补齐漏掉的源文件；普通事件和增量周期仍按已知路径处理，云端规则保持原状。源目录补扫的产物阶段仍只执行实际差异，显式完整产物核对继续由管理员触发。系统迁移定义使用唯一非空 `managed_key`，启动只补缺失定义，不收编同目标手工计划，也不覆盖用户在计划任务页修改的 Cron；仅显式修改对应业务周期或启用状态时同步该 managed 定义。

自动分类入库采用 MoviePilot 的“媒体类型目录 → 类型内分类目录”层级原则，但保持 OhMyCine 自己的 Profile、任务快照和执行器实现：所有新任务先固定进入 `电影` 或 `电视剧`，再进入对应 Profile 分类、作品和季目录。本地、115 同源、跨数据源、插件下载与自动追更共享同一规范化模板；升级不会改写已排队任务的冻结模板或自动搬动已有文件。

电视剧详情现已提供 MoviePilot 风格的多季订阅入口，并在创建前展示站点顺序、下载器、目标媒体库、检查周期、分辨率/编码/来源/发布组、包含与排除词、做种/年龄/大小、单次资源上限和下载优先级。保存后形成版本化、无凭据的执行快照；以后修改全局配置不会漂移旧订阅，编辑通过 revision CAS 生成下一版。到期订阅只创建持久 `follow-search` Job，Worker 重新验证 owner 权限和配置，复用 `MediaCoverageService`、多语言身份搜索、SiteService opaque result claim 与 DownloadService；它不持久化真实 torrent/magnet URL，也不直接调用下载器或移动文件。明确缺集先建立逐集 claim，再由稳定排序与集合覆盖选择单集、多集或整季资源；下载仍沿用 Download → Transfer → Import → STRM/refresh/notify 流水线。`active|paused|completed|blocked` 状态、运行记录和安全错误可在订阅管理页查看，`completed` 只表示所选季已有可信完结依据且实际文件完整入库，终止自动搜索并保留历史；连载剧仅补齐当前已播集时保持 `active`，继续定期检查。旧 `completed` 且仍带下一次检查时间的记录按当前补齐兼容处理，使用本地目录事实和常规执行逐步核对。

下载预分类完成后 Server 不只设置 qBittorrent Category，还必须显式调用 `setLocation(暂存目录/分类)` 后才恢复下载；因为用户关闭 Automatic Torrent Management 时，单独修改 Category 不会改变保存位置。入库源解析仅对旧任务兼容查找暂存根目录，新任务的正常路线始终是分类目录。`copy|symlink` 入库后进入独立做种管理，按任务快照的时长/分享率条件采样；`copy` 达标后删任务与暂存源数据，`symlink` 只删任务并永久保留链接源，`move` 入库后以 `deleteData=false` 清理 qBittorrent 任务。自动清理默认关闭。

下载器与最终媒体库的组合现在由 `POST /api/v1/download-routes/preview` 统一判定。请求只接受 `downloader_id`、`source_kind`、可选 `site_id` 与预计字节数；响应为每个启用媒体库返回冻结候选路线 `same_source_local | same_source_provider | cross_source`、是否可执行、稳定原因码、是否需要 Server 受管暂存以及安全的所需/可用空间摘要。新建下载、发现资源下载和自动追更都消费这一权威矩阵，提交时 Server 会重新执行同一组来源、站点、数据源 identity、读写 capability、provider root 与暂存空间校验；浏览器不能根据 qBittorrent、115 或 Storage 展示类型自行推断兼容性。同源本地继续使用本地转移能力，同一 115 Connection 继续使用云端原生移动/复制，只有数据源 identity 不同才物化到统一受管暂存后再放置或上传。Download/Transfer 安全 DTO 只投影任务创建时冻结的 `route_kind`，不暴露 Connection identity、绝对路径、provider item、临时 URL 或私有 checkpoint。

115 App 手工内容的自动摄取目标独立于显式下载路线：每个 115 Connection 最多有一个启用的默认入库媒体库，通过 `GET /api/v1/connections/{id}/default-ingest-library` 查询、`PUT /api/v1/media-libraries/{id}/default-ingest` 原子替换、`DELETE /api/v1/connections/{id}/default-ingest-library` 清除。它只服务下载器的“自动监听生活事件”；离线下载、分享转存、站点下载与自动追更仍固化各自明确选择的目标。没有有效默认库时不得开启监听，也不得按媒体库顺序兜底。媒体库配置不再提供第二个摄取目录或下载器绑定。

下载完成后自动生成的 TransferTask 现已拥有独立 `/automation/organization` 媒体整理工作区。`GET /api/v1/transfers` 提供 own/all 范围内的稳定分页、`active|history|all` 范围、状态/媒体库/分类/方式/标题筛选、完整可见范围的筛选选项和真实统计；管理端默认“进行中”，终态记录进入“历史记录”，详情复用 transfer Job 的 attempts、timeline、ActionRequest 与阶段重试。失败、已取消和已完成的整理记录可通过 `DELETE /api/v1/transfers/{id}` 清理，操作复用 `jobs.control_own/all` 并二次确认；它只删除 TransferTask 和对应 transfer Job 执行历史，不删除 DownloadTask、下载器任务、暂存/源文件、媒体库文件或做种记录。Transfer worker 仅保存最多 100 项、48 KiB 内的目标相对命名结果摘要，读写两端均拒绝绝对路径、遍历与控制字符；私有 manifest、暂存/Storage 根、provider task ID 和原始错误不进入 API。这里不创建手动整理任务，手动选择文件与操作归后续“文件管理”。

Server 已完成管理基础与 Web UI v0.2 壳层：Go/Gin + SQLite/GORM、显式版本迁移、首次 owner 设置、opaque HttpOnly Cookie 会话、CSRF/Origin 防护、登录限速、用户/角色/permission catalog、多角色权限并集、审计基础，以及 Vue 3 管理端的分组导航、统一顶栏、用户管理二级路由、日志中心入口、响应式抽屉和混合型仪表盘。生产方向使用 `webui` build tag 将 Vite `dist` 嵌入 Go 二进制；默认 `go test` / `go run` 不要求 `dist` 存在。

当前版本已实现 local 与 115 数据源基础：管理员从统一“数据源”页面先选择本地目录或 115 网盘；本地根继续执行绝对路径、Reparse Point 和只读探测校验，115 Cookie 由 Connection AES-GCM 加密保存并可被多个 provider root 复用。115 云目录选择使用绑定 actor、Connection、Storage、Storage 根、provider directory ID、用途和过期时间的 opaque token，Storage 保存稳定 file ID 与显示路径，不保存 Cookie、pickcode 或临时直链。MediaLibrary 可继续从 Storage 根选择任意下级媒体目录，私有保存稳定 provider root ID，并从该 ID 执行 bulk-tree 全量扫描；创建数据源本身不会扫描媒体，删除配置不会修改真实文件或网盘内容。媒体服务器连接、目标绑定、持久刷新任务和 Player 媒体变更通知已经接入；其余 Storage Destination、STRM/302 纵向能力仍按各自路线图继续完善。

115 大媒体库扫描现采用“Provider 分页枚举 → 固定 128 个本地处理 worker → 每批最多 5,000 条 staging/checkpoint → 完整快照原子发布 → 持久后台识别”的分段流水线。128 只负责路径规范化、过滤、解析和去重；115 HTTP 并发由媒体库配置实际控制并硬限制为 32，且与交互/播放直链通道隔离。旧 catalog 在完整 generation 发布前始终可见，partial 或缺页快照不能删除未见条目、识别、合集或托管产物。基础目录发布后立即允许浏览并排队 STRM/封面，只有新增、物理变化或缓存失效的作品才访问 TMDB；识别完成后以同一 generation 的 refresh serial 再次刷新元数据产物，避免基础产物先完成造成永久缺少 NFO/海报。

目录结构诊断同样从 catalog 发布事务中解耦：媒体库首次建立或 Storage/相对根/provider 根身份真正变化时生成新的来源版本，完整目录发布与后台识别收敛后只自动诊断一次；普通全量/增量扫描、服务重启、页面读取和人工识别不会对已完成来源版本重复触发，管理员仍可随时手动重新诊断。后台分批读取当前 generation，并用固定 128 个本地 worker 计算视频与伴随文件目标。缺少季集等信息项不进入默认处理列表，非法路径、模板不可用、重复视频目标和伴随文件冲突按完整问题与冲突成员正常化入库并由 Server 分页。确定性的目录/文件名不一致项（包括视频与 JPG、字幕等伴随文件）在全局或按类型预览时由 Server 跨页自动纳入，不需要逐项建立人工选择；冲突、识别失败、模板及非法路径仍等待明确决定。管理端显示排队、处理中、检查进度、分类计数和 scan-run 关联；诊断始终只读，只有终态问题结果才能生成冻结预览，并在用户再次确认后进入独立修复 Job。数据库、队列或代际基础设施故障才显示“目录结构诊断系统失败”，且不改变已发布 catalog 的成功状态。

扫描日志复用统一 runtime log center，并用 `library_id + scan_run_id + generation + scan_kind` 串联枚举、128-worker 处理、staging、发布、识别和产物调度。info 级记录节流后的分页/批次进度、耗时、有效并发、结果和最多 20 个变更样本，debug 级才记录逐媒体安全动作；媒体名清除控制字符并拒绝 URL/绝对路径。Provider ID、私有物理根、未经受控根验证的 provider 路径、Cookie、请求 URL、响应体、原始错误、SQL、checkpoint 与 source fingerprint 均不得进入控制台、JSONL、API 或 WebUI。业务执行记录仅允许“配置显示名＋已经验证的受控相对位置”，不放宽其它日志字段的脱敏规则。

Server 管理端现将媒体库配置和内容浏览分开：原 `/system/media-libraries` 仅改名为“媒体库管理”，发现分组新增“媒体库”海报墙。单库继续使用现有 catalog；“全部库”在后端完成稳定身份去重和正确分页，只以媒体类型 + TMDB ID 合并可信匹配，未匹配作品保持库隔离。作品详情展示扫描事实中的真实文件与季集覆盖，并通过 opaque work token 组合现有 TMDB 候选、人工覆盖、清除覆盖和重新刮削；普通重新刮削不移动源文件。源文件删除使用独立 `media_libraries.media_delete` 权限和 preview/confirm：只作用于一个明确媒体库的当前作品，本地逐文件复核 canonical root/Reparse Point，115 逐项复核 Storage/库根 ancestry 与稳定身份后送入回收站；完成项持久 checkpoint，catalog 收敛后再调度产物、STRM 和媒体服务器刷新。

Emby 不作为文件数据源展示，而进入独立“播放器管理”工作区。页面复用通用 Connection 记录和既有权限，以卡片展示真实探测状态、受控的服务器版本/媒体数量聚合摘要，以及默认关闭的签名 STRM 302 gateway。API Key 加密保存且永不回填；gateway 与 Web/API/STRM 共用 Server 主端口，复制地址只使用全局 `OMC_PUBLIC_ORIGIN`。默认监听 `0.0.0.0:3000` 与默认 advertised origin `http://127.0.0.1:3000` 明确分离，wildcard 地址不能进入持久 URL。为兼容不返回 CORS Header 的 115 CDN，网关修补 Emby Web 固定播放器资源中的远程 DirectPlay `crossOrigin` 赋值，并在固定 HTML 壳优先加载一个网关同源、不可配置的兜底脚本以覆盖旧模块缓存；同一固定脚本还可按网关开关提供设备适配的外部播放器入口和 Emby 背景图横向图库。外部播放器只接受本系统 PlaybackInfo 返回的短时 ticket，不传递 Emby/115 持久凭据或最终 CDN 地址；图库只使用当前 Emby 会话可见图片且无第三方前端依赖。其它 HTML/静态内容仍透明代理，不提供任意脚本注入。

Player 现已通过独立 `ServerDataSource` 接入 Server 媒体目录。用户首次在 Player 输入 Server 用户名和密码，Server 只在该次验证后签发可撤销的 `omc_player_` device token；数据库仅保存 token 与设备 ID 的不可逆摘要，Player 密码不持久化，device token 进入 Player provider-specific 安全凭据库。`/api/v1/player/*` 使用独立 Bearer 中间件并注册在浏览器 Origin/CSRF 边界之外，Bearer 不能进入 Cookie 管理 API；停用用户、重置密码、同设备重新登录、登出或显式撤销都会使对应令牌失效。Player 专用 DTO 只返回安全媒体库、作品、版本和身份投影，不返回绝对路径、115 provider ID、Cookie、Emby API Key、signed STRM URL 或上游临时地址。

当前物理媒体作品的 catalog、详情、搜索、收藏、合集与总览响应均提供 `added_at`：取作品当前可见源条目 `created_at` 的最大值，表示 Server 首次收录这些条目的时间；`modified_at` 继续表示源文件修改时间。重复扫描、重新识别和元数据刷新保留已有条目的 `created_at`，新增分集或版本才推进作品的 `added_at`。最近入库在分页前按 `added_at` 倒序、媒体库 ID 和作品身份排序；同批收录时使用后两项稳定决胜。Player 使用当前总览与 `added_at` 契约，不提供旧 Server 的名称或文件时间排序兜底，必须先更新 Server 再更新 Player。

Player 图片契约在 `/api/v1/player` 的 device Bearer 边界内交付：catalog/详情作品沿用 `poster_url`、`backdrop_url`，新增最多八张 `still_urls`；`people[].profile_url`、`versions[].poster_url/backdrop_url/still_url/episode_still_url` 与历史 `episode_still_url` 均由当前 TMDB 快照安全图片身份生成 `/api/v1/player/discovery/images/tmdb/:token`。历史中的 Server 作品海报和背景也由 Server 当前快照重建，忽略客户端上传的外部图片；Emby/Jellyfin 自身图片仍由其服务器提供。浏览器管理端继续使用 Cookie 边界上的 `/api/v1/discovery/images/...`；媒体库及分类封面继续沿用现有受控静态资源路由。

Player 的观看历史、收藏和合集现由 Server 提供可选的多设备持久层，同时保留 Player 本地数据库作为离线后备。历史增量合并和分页读取、收藏及手工合集全部按 device token 对应用户隔离；媒体操作只接受可重新解析到当前可见 catalog work 的不透明标识。电影识别快照额外保存 TMDB `belongs_to_collection` 的 ID、名称和安全图片文件标识，首次成功扫库会在同一事务内建立自动合集，后续完整扫描幂等补齐并清除已离库的 TMDB 自动成员，partial 扫描只增不删；同一作品多版本只计一次，至少两部不同电影时才对用户显示。自动对账不修改手工合集或手工成员，系统合集返回时仍按用户的媒体库权限过滤。

Server 的 Notify 阶段以 `MediaLibrary.content_revision` 和持久 `media_library_changes` 为权威边界：完整扫描或人工识别修正只在真实 catalog/metadata 变化时推进一次 revision；需要 STRM/NFO/JPG 或 cleanup 的变更先保持 pending，匹配的当前 artifact generation 成功后才转为 ready。ready 变更同时、互不等待地推进所有启用 Emby/Jellyfin 目标的 desired revision，并唤醒 Player 长轮询。`media_server_refresh` Job 只保存 target ID，按目标合并并在执行时读取最新 revision、手动 generation 和加密 Connection；认证/配置错误安全失败，网络不可用/限流走有界重试，重启后恢复。Player 使用 device Bearer 请求 `GET /api/v1/player/media-changes?cursor=...&wait_seconds=12`，持久 cursor 补偿断线；历史过旧返回 `resync_required`，响应不含路径、provider/upstream ID、凭据或播放地址。

Player 通过同一个受 Bearer 保护的 entry stream endpoint 播放 Server 媒体，但 Server 按 Storage 类型安全分流：本地条目从注册 Storage 根和媒体库相对根逐段校验，拒绝越界、symlink、junction/Reparse Point 与目录后直接提供 GET/HEAD/Range 文件流，绝对路径不进入 DTO、错误或日志；已生成 STRM 的 115 条目不读取 `.strm` 文本，也不经过 Emby，而是再次校验 active managed STRM artifact，复用 `SignedProxyService.ResolveArtifactForClient` 解析当前设备的短期 115 地址并返回 302。Player Windows/Android 原生播放桥只把 Bearer 发给 Server origin，跨 origin 跳转前删除 Authorization、Cookie 和其它私有 Header，同时保留 Range。Player 媒体 DTO 还从持久化 TMDB 快照投影原始标题、评分、时长、类型、导演、编剧、演员、IMDb/TMDB ID 与有界背景图身份；旧快照没有图片数组时回退现有单张背景。Server 与 Player 直连 Emby 的聚合去重使用 TMDB 作品身份及 `MediaArtifact.OpaqueID` 精确版本身份；Emby 实例仅以规范化 `SystemId` 的不可逆指纹判断，同名、同地址或不同认证方式均不作为相等依据。配置同步和多设备设置/进度同步不属于这一接入切片，连接 Server 不会自动导入或上传 Player 数据源配置。

Server 管理的本地、115 与插件在线媒体库遵循“索引所有者生成封面”。物理库从仍有当前 Entry、与页面实际 `library ID + category + media kind` 分类一致且带有效 TMDB 海报/背景快照的 distinct 识别记录选择候选；低置信结果即使在整理工作流中仍为 `unrecognized`，只要该条目已经按快照归类并有安全图片路径，也不能被封面查询错误丢弃。插件通过 `library.artwork_candidates` 只返回稳定媒体 ID 和连接绑定的 Host asset UUID。Server 最多选择 9 项并按媒体与图片去重；成功解码不足 9 张时确定性循环补齐九个槽位，再按 `315426987` 顺序、三列 `-15.8°` 旋转、410×610 单元生成 1920×1080 的风格 3 JPEG，这与参考插件先补齐 `1.jpg`～`9.jpg` 的语义一致。生成键只用于复用，Player 看到的 `artworkRevision` 和路径摘要必须是实际 JPEG bytes 的 SHA-256；候选、上游 URL、Cookie 和 asset UUID 不进入 DTO。动态封面 URL 使用 15 分钟量化时间桶的短时 HMAC，响应为 private 短缓存；恶意超大解码尺寸、签名篡改、过期或缓存缺失均安全失败并继续使用静态兜底图。

在线插件 feed、search、detail、history 及导航响应中的外部图片 URL 在 Server 边界替换为 `/api/v1/player/artwork/:opaque`；注册时绑定当前启用的插件包 generation、连接和已批准的 `network.http` 域名，读取时再次验证这些状态。图片代理使用 Host 的 HTTPS、公共 IP/DNS、跳转与禁用环境代理控制，并只返回最多 5 MiB 的 JPEG/PNG/WebP/AVIF 有效图片；上游 URL、查询令牌、Cookie 和原始错误不会进入 Player DTO。图片引用在同一进程内稳定、最多存活 15 分钟；Player 图片缓存保存已获取的字节，失效引用需要刷新媒体响应。

Server 同时已实现独立的 `MediaClassificationProfile`：它保存版本化的 movie/tv 逻辑分类规则，提供受控管理页、严格校验、复制、乐观 revision 和纯 Go matcher，供 `MediaLibrary` 选择。内置 `default-v1` 与 Player v1 默认分类语义一致，但 Server 不读取或执行 Player 配置。Profile 自身不选择 Storage 或执行文件写入；MediaLibrary 将 Profile 与最终存储边界、排序、转移/冲突策略及命名模板组合起来。下载任务选择媒体库后快照整套路由，先用该 Profile 给 qBittorrent 预分类，完成后再由独立 Transfer Job 入库。

Profile 的预识别现已内置用户指定的 MoviePilot-Help `TV.txt` 与 `anime.txt` 固定离线快照，默认按 TV → anime → 用户自定义规则执行。快照固定到明确 commit，随源码保存来源、SHA-256、同步日期和 MIT 许可证；运行时不访问 GitHub。322 条有效规则完整支持屏蔽、替换、集数偏移、捕获替换、前后查找和直接 TMDB ID 提示，并对兼容回溯正则设置输入、单次匹配、总耗时和应用次数上限。直接 ID 仍必须由 Server 向 TMDB 按类型/ID 验证后才能分类。每个 Profile 可以关闭任一只读内置词包，复制保留选择；下载任务会把词包、用户规则、分类规则和命名模板一起快照，后续修改不会改变在途任务。

`MediaLibrary` 基础现已落地为只读索引边界：每个库引用一个 Storage、一个经目录选择令牌校验并持久化为 provider-relative 的根、一个分类 Profile，以及独立的全量/增量计划、扩展名、忽略规则、metadata 匹配与 provider 限速配置。新建并启用后自动执行首次全量基线，成功后才挂接该库独立的 watcher，并立即执行一次 catch-up reconciliation 覆盖交接窗口；初始化失败时保留配置、显示安全错误码与下次指数退避时间，也可仅唤醒该库“立即重试”。115 Connection 另有独立生活事件轮询：首次只锚定最新事件，后续将白名单化的创建、移动、重命名和删除事件连同 `(update_time,event_id)` 游标原子持久化，再同时唤醒关联媒体库和同 Connection 的 115 离线下载任务；监听不占额外 Job 队列，单连接失败不影响其它连接，媒体库周期 reconciliation 与离线任务低频状态查询分别负责补漏。文件 Entry 继续作为扫描事实层，并持久化 `work_key/series_title`；用户可见 catalog 在 SQLite 中先按作品聚合再分页，电视剧按 Series -> Season -> Episode 按需展开，原始 `/entries` 保留为分页诊断接口。管理端 `/system/media-libraries` 提供真实 total、标题搜索、类型筛选、20/50/100 页大小和取消过期请求的作品清单。local 与 115 已接入只读扫描；受控 STRM 输出目录仍由后续纵向切片接入。

媒体库扫描和下载完成现在共用同一 provider-neutral 识别核心：local、115 以及未来 OpenList/Alist、CloudDrive2 adapter 只枚举文件事实；统一分组层负责根目录电影、剧集季目录和 BDMV/VIDEO_TS 发行目录；随后才执行 Profile 预处理、文件名/父目录/包名候选、TMDB 验证和分类。TMDB 请求不在数据库事务中进行，提交前重新校验来源、Profile revision 和 generation。匹配结果默认缓存 30 天，无匹配缓存 30 分钟，临时网络失败缓存 5 分钟，凭据缺失/认证失败不做长期负缓存。扫描事件仍按媒体库独立并发且不占任务队列；当前 local watcher 与 115 生活事件会合并唤醒同一完整只读 reconciliation，未变化识别单元通过指纹/缓存避免重复 TMDB，请求；周期扫描继续补漏。

自动识别不会把 TMDB 第一条搜索结果直接当成答案：`internal/mediarecognition` 先把包名、provider-relative 文件集合、季集/光盘结构和 Profile 预处理结果解析成有理由的结构事实与查询变体；TMDB 召回同时覆盖 movie/tv、年份精确/±1/无年份，并只对初排前三名补充 alternative titles、translations 和季信息。统一排名器再按 Unicode/标点/空白/简繁等价标题、年份、类型、季集、文件集合、一致性、唯一性和弱流行度证据排序，对胜出身份执行 `GetByID` 复验。confidence 只负责排序、风险提示和 AI 分流，不再是 Download 或 Transfer 的硬闸门：未启用 AI 时，只要总分与标题相似度不低于版本化的 0.35 极低线，低分或同分也按稳定排序选中最高候选并标记 `provisional`；无候选或极低结果建立 `local_provisional`，进入可见待整理状态而不堵塞其它任务。启用 AI 后，`low_confidence` / `candidate_conflict` 只允许模型在最多五个既有候选中仲裁；极低或无候选时只允许模型生成结构化查询词，再由 Server 重搜和复验。AI 输出不能直接下载、移动、删除或锁定身份，失败时回到同一确定性兜底。

下载前、下载完成后与 Transfer 不再各自产生相互竞争的识别结果。DownloadTask 持久化带 `source/status/locked/revision` 的 `MediaIdentitySnapshot`；下载前建立身份，完成后只用真实清单补全逐文件季集/版本事实，Transfer 仅校验身份、目标和文件安全。来源区分 `manual`、`direct_id`、`automatic`、`ai` 与 `local_provisional`；人工 TMDB 复验写入 `manual + verified + locked`，后续自动识别、AI、重试和目标修改均不能覆盖。剧集解析共享同一逐文件事实，覆盖 `S01E01`、`1x01`、`EP01`、`第01集`、`- 01`、`[01]` 与 `[01v2]`，并结合包级骨架排除年份、分辨率和位深；TV 多视频全部无法确定集号时保留完整来源并返回专用“集号待整理”，不再退化为只选最大视频。`HQ`、尾部发布组、多集目录与 `CC MA 2.0` 等尾部版本/音轨片段属于结构化规格证据，`1566`、`1917`、`3 Body Problem`、合法连字符和方括号标题不得被盲删。冻结的离线 corpus/report 用于回归比较，必须明确资料与许可证边界，不能冒充真实运行 MoviePilot、Emby 或历史 Server 的横向实测。

v25 新增媒体库识别单元和安全缓存持久化，Entry 关联识别投影，扫描记录显示匹配、未识别、缓存命中和识别失败数。缺少 TMDB、认证/网络失败或完全无候选不会让文件枚举失败；普通低置信结果保存为自动暂定身份，极低/无候选保存为本地暂定身份并进入待整理。管理端媒体清单提供全部、已识别、待整理和人工匹配分页；列表只显示文件 basename 与有界作品目录名（Season 目录上提到剧名），不返回完整 provider-relative path、物理路径或 Provider ID。管理员可单项重试；无法形成有效标题时重试持久化 `recognition_input_invalid` 单条结果而不抛出 TMDB 通用请求错误。手动整理允许编辑标题、movie/tv 和可选年份，搜索最多十个安全 TMDB 候选，最终仍只提交 TMDB ID/type 由 Server 复验；保存身份后进入现有只读结构诊断与移动预览，不直接移动文件，并可随时清除人工覆盖。更换 Storage/媒体库根/provider root 时，旧 Entry、识别单元、人工覆盖和扫描记录在同一事务内清空，再自动建立新基线；扫描和人工识别本身不会移动、重命名、上传或删除来源文件。

识别错误后的修正由受控的“预览 → 确认 → 幂等 Job”完成。下载历史、媒体整理历史和媒体详情均可发起修正；Server 先按当前媒体库 Profile revision 重新分类并展示旧位置到新位置、重命名、伴随文件和冲突预览。确认使用仅保存 SHA-256 的 256-bit 短期 opaque token，绑定 actor、Transfer、媒体库、identity revision、managed manifest 摘要、规则 revision、冲突策略和五分钟过期。执行只操作 Transfer 完成时登记的托管清单：本地重新校验根边界和 symlink/junction/Reparse Point，115 重新校验稳定 item ID 与 root ancestry；v50 前没有 ownership manifest 的旧任务安全拒绝自动重整。成功后重建 NFO/JPG/STRM，复用普通 reconciliation，并进入 Player 与 Emby/Jellyfin 刷新链；失败可重试且不会丢失旧 identity 或扩大文件操作集合。

Server 运行日志已经形成独立基础设施：zerolog 事件在统一脱敏后同时写入 stdout 与本地 JSONL，默认按 20 MiB 切割、gzip 压缩，并以 10 个分片、30 天和 500 MiB 三项上限清理最旧历史。管理端顶栏日志中心通过 `logs.read` 查询并组合筛选模块、组件、插件和业务关联 ID；导出和策略修改分别由 `logs.export`、`logs.configure` 控制。运行日志与 SQLite 审计日志分域、分权、分开保留，日志文件故障时 Server 降级为 stdout 而不退出。

业务执行日志复用这一个 JSONL 存储，统一记录中文对象、动作、原因和实际结果，用 `job_id`、`follow_run_id`、`attempt_number` 区分任务及执行轮次；`task_id` 继续表示业务任务。任务详情默认展示执行摘要与按发生顺序排列的过程，订阅运行记录提供“查看本轮过程”，原队列状态和执行尝试作为辅助信息保留。新增 `GET /api/v1/jobs/:id/execution-logs` 与 `GET /api/v1/follows/:id/runs/:run_id/execution-logs`：普通用户只看自己当前有权查看的执行，不需要全局 `logs.read`，每条返回前重新校验当前库、站点和下载器权限；资源权限撤销后不通过旧句子、样例或链接泄漏信息。

追更的查询名称数、累计返回条目、筛选后候选、已接受提交、新建和复用任务各自保持真实单位。下载器受理不表示下载完成，移动确认不表示改名成功，媒体服务器受理刷新也不表示索引完成。日志为被动观测，不增加网盘请求、扫描或文件操作，不改变选路、幂等和重试策略。过程查询使用固定快照与有界分页；缺失、部分或降级历史明确说明，不能用日志缺失推断业务没有执行，也不回填旧版本事实。全局日志查询、筛选项和导出同样与当前库／站点／下载器范围取交集，不额外要求任务或 Follow 读权限；有资源限制时，无法证明关联的保护域旧记录整行隐藏并标记部分返回。已知不完整的 gzip 导出通过 `X-Log-Partial` 告知页面，原导出格式保持不变。

下载器纵向切片现已接入真实持久队列：管理员可创建、编辑、测试和删除 qBittorrent 连接；qBittorrent 下载目录不再属于某个下载器或 Storage，而是在 `/system/settings` 通过全局 Server 目录选择器配置一份统一绝对暂存目录，支持 Server 可见 Windows 盘符/UNC 与 Linux 挂载点。115 原生离线下载器则受 provider 约束：复用一个 115 数据源的加密 Cookie，并通过 Storage-scoped 目录令牌选择该数据源根内任意子目录；数据库私有保存稳定 provider directory ID，管理 API 只显示数据源名和 Storage-relative 路径。115 离线任务以生活事件广播作为低延迟完成检查信号，事件到达后立即重新读取任务状态和输出清单；20 秒低频查询继续作为漏事件补偿，等待期间只刷新本地 Job lease，不把生活事件直接当作完成事实。管理端通过顶部页签切换进行中、历史记录、新建下载、做种管理和下载器管理，不再把所有区域纵向平铺；`GET /api/v1/downloads?scope=active|history|all` 按 download→transfer→seeding 完整流水线判定范围，失败或未收口的后续仍留在进行中。取消会先调用 provider `Cancel(taskID, false)` 删除下载器任务并保留文件，成功或 task-not-found 后才停止 OhMyCine 后续流水线、释放 Follow claim 并保留 cancelled 历史；provider 失败时不伪取消。failed/cancelled/completed 终态默认移除记录并保留源文件；已知 provider 任务仍执行非破坏性清理，暂时不可访问时保留私有控制继续收尾，不阻止本地记录移除。只有用户显式勾选清理源/临时文件才传 `delete_data=true`，文件清理受理与实际删除完成分别表达。尚未原生提交的准备失败使用有限重试，取消后结束准备占用并释放下载名额；目录或种子准备回执不能代表一个已运行的离线下载。Submit 与取消竞态时，迟到 provider ID 会先持久化再立即用 `false` 清理，失败留下可诊断重试事实。保存和执行均重新校验路径、symlink 与 Reparse Point，下载任务入队时快照绝对路径、媒体分类 Profile revision、来源/目标数据源身份和 route version；旧 Storage-relative/无 route 快照任务只走旧兼容执行器，不会被升级后静默重路由。下载完成会同时持久化 provider 完整清单与安全入库清单，只有识别、转移和目标对账全部成功后才精确清理二者差集；任何 partial、非子集、路径/文件变化都会保留数据。qBittorrent `copy|symlink` 将该清理延后到做种收口，115 只按已验证稳定 item ID 送回收站，不递归猜测目录内容。TMDB 凭据按“用户 AES-GCM 自定义凭据 → 部署凭据 → 正式构建内置应用凭据”解析，并显式区分 v4 Read Access Token/Bearer 与 v3 API Key/`api_key` query；管理 API 只显示来源和类型，清除自定义凭据自动回到下一级。v11 前的 Token 密文不重写并继续按 Read Access Token 使用。默认 API 优先短域名且只在网络错误时回退旧域名，401/403 或其它 HTTP 响应不回退；自定义 API 与图片 HTTPS 前缀分别通过固定真实请求测试成功后才独立保存。裸磁力先获取 metadata、暂停并复用 `ParseFilename + TMDB + classification.Classify` 做轻量刮削，再把结果安全映射为暂存根内的 qBittorrent category 后恢复下载；缺少凭据、认证/网络失败、无结果或低置信时自动归入 `未识别`，不阻塞后续任务，完成后再次复核。qBittorrent 新旧 API 与 OMC tag 幂等接管和 115 原生离线下载均已覆盖。最终媒体库不再由下载器介质硬限制：local→local 与同一 115 Connection→同一 115 Connection 保留原生整理；local→115、115→local 和不同 115 Connection 之间使用统一受管暂存、空间预检、完整 SHA1 校验、上传/放置和目标对账，上传成功不会提前删除仍在做种的 qBittorrent 源。Transmission、OpenList/Alist 与 CloudDrive2 的具体写入 adapter 仍由后续切片实现。

115 转存不再配置独立侧栏、媒体库级绑定或“中转目录”。下载页选择 115 Downloader 后，在同一表单切换“离线下载 / 分享转存”，两者共用 Downloader 下载目录并分别使用 `omc-<task-id>` 子目录，由 Download Worker 独占。权威 `SiteType=pt` 的结果只能进入非网盘 BT Downloader，绝不转 magnet；`SiteType=bt` 的站点可直接提交受支持 URL/magnet，返回 `.torrent` 时经有界 bencode 解析并按原始 `info` 字节计算 BTIH 后转 magnet 交给 115，未知来源 fail closed。115 provider 状态按 `0 等待、1 运行、2 完成、-1 失败` 解释。

Downloader 可选“自动监听生活事件”：生活事件唤醒后以下载目录事实为准，跳过 `omc-*`，只接管稳定的普通直接子项，并按 `Connection + Downloader + provider item ID` 唯一 claim。每个 115 Connection 必须先显式选择且最多只能选择一个启用的 115 MediaLibrary 作为自动监听默认入库库；没有默认库时禁止开启监听，切换默认只影响之后接管的新内容，显式离线、分享、站点下载和追更始终使用各自固化的目标。分享与手工转存不另建识别/整理实现，而是继续经过统一包过滤、Profile/TMDB 识别门禁和 TransferService；旧 MediaLibrary intake 字段只保留读取兼容，新 UI 不再写入。分享链接、提取码、provider item ID、Cookie、完整 provider 路径和上游正文均不进入 Job payload、API、WebSocket、日志或审计。

元数据产物仍遵循统一“识别/TMDB 快照是数据库唯一真相，按媒体库策略投影”的后续设计：本地媒体库在媒体文件旁生成 NFO/JPG；云盘启用 STRM 时在本地 STRM 投影目录生成 STRM/NFO/JPG；云盘未启用 STRM 时默认只保存数据库元数据，并允许媒体库显式开启旁挂文件上传。这个开关必须和真实 NFO/JPG/STRM worker 同时交付，当前分享接管切片不提供无执行效果的占位设置。

管理端通过 Server 目录选择器注册本地 Storage，而不是使用浏览器原生文件选择器或自由文本路径。`storages.browse` 单独保护 Server 进程可见根与单层子目录枚举；Windows 显示当前服务账户可见盘符/映射盘，Linux/NAS/Docker 只显示进程命名空间中的 `/` 与实际挂载点。导航和选择使用短期、签名、用途隔离的令牌，UI 不拼接路径；保存时仍重新执行 `CanonicalizeRoot`、Reparse Point/symlink 拒绝、唯一性和只读探测。该浏览器不递归扫描、不返回普通文件，也不提供创建、改名、移动、删除、上传或预览。

这里的 `Storage` 表示“Server 能安全访问的提供方根和能力快照”，而 `StorageDestination` 表示“媒体最终放在哪里、使用什么放置/STRM 策略”。二者不能合并：一个 Storage 可在后续被多个 Destination 引用，Storage 本身不做媒体分类、扫描或写入决策。

版本化目录启用后，修改媒体库来源会原子切换到新来源的空目录，旧文件不会被移动或删除；历史身份不会绑定到新来源的同名文件。Storage 根目录、115 账号或启用状态的修改需要同时更新关联目录的来源隔离边界，一次最多处理 4 个版本化媒体库；超过上限会返回冲突并提示先拆分存储来源，不会先保存一半。仅修改 Storage 名称不受该限制。存储检测只更新本次来源的健康字段，检测期间来源发生变化则要求重新检测，不会覆盖新配置。

Server 管理端的目标导航、顶栏、12 列仪表盘、用户管理内部层级、权限可见性和响应式规则见 [Server Web UI 设计](08-server-web-ui-design.md)。本文仍负责后端业务、API 与数据模型，不在此复制界面设计全文。

## 2. 技术栈

| 组件 | 技术 | 说明 |
|------|------|------|
| 语言 | Go 1.22+ | 并发模型好，交叉编译简单 |
| Web框架 | Gin | 高性能HTTP |
| ORM | GORM | 数据库操作 |
| 数据库 | SQLite (默认)；PostgreSQL (未来可选部署) | 轻量默认，可扩展 |
| 任务调度 | robfig/cron | 定时任务（追更、STRM同步） |
| 配置管理 | Viper | YAML配置 |
| 日志 | zerolog | 结构化日志 |
| CLI框架 | Cobra | 命令行参数 (仅CLI组件) |
| 容器化 | Docker + docker-compose | 部署 |

## 3. 项目结构

```
ohmycine-server/
├── cmd/
│   └── server/              # 主服务入口
│       └── main.go
│
├── internal/
│   ├── config/              # 配置管理
│   ├── database/            # 数据库连接与迁移
│   ├── models/              # 数据模型 (GORM)
│   ├── handlers/            # HTTP Handlers (API层)
│   │   ├── connection.go    # 连接管理 API
│   │   ├── destination.go   # 存储目标 API
│   │   ├── category.go      # 分类规则 API
│   │   ├── site.go          # 站点管理 API
│   │   ├── download.go      # 下载管理 API
│   │   ├── discovery.go     # 发现页 API
│   │   ├── transfer.go      # 转移任务 API
│   │   ├── strm.go          # STRM管理 API
│   │   ├── file.go          # 文件管理 API
│   │   ├── user.go          # 用户管理 API
│   │   ├── media.go         # 媒体库 API
│   │   ├── sync.go          # Player↔Server同步 API
│   │   └── settings.go      # 系统设置 API
│   ├── services/            # 业务逻辑层
│   │   ├── connection.go    # 连接管理服务
│   │   ├── destination.go   # 存储目标服务
│   │   ├── category.go      # 分类规则服务
│   │   ├── site.go          # 站点管理服务
│   │   ├── download.go      # 下载服务
│   │   ├── discovery.go     # 发现页服务
│   │   ├── transfer.go      # 转移引擎
│   │   ├── strm.go          # STRM管理服务
│   │   ├── scraper.go       # 元数据刮削
│   │   ├── follow.go        # 追更服务
│   │   ├── user.go          # 用户服务
│   │   └── notify.go        # 通知服务 (Emby/Player)
│   ├── middleware/           # HTTP中间件
│   │   ├── auth.go          # Cookie Session 认证、CSRF 与权限中间件
│   │   ├── cors.go          # CORS
│   │   └── logger.go        # 请求日志
│   └── scheduler/           # 定时任务调度
│       ├── follow.go        # 追更定时任务
│       └── strm.go          # STRM定时同步
│
├── pkg/
│   ├── cloud/               # 网盘驱动抽象层
│   │   ├── driver.go        # 驱动接口定义
│   │   ├── registry.go      # 驱动注册
│   │   ├── aliyun/          # 阿里云盘
│   │   ├── pan115/          # 115网盘
│   │   ├── quark/           # 夸克网盘
│   │   ├── baidu/           # 百度网盘
│   │   ├── tianyi/          # 天翼云盘
│   │   ├── uc/              # UC网盘
│   │   ├── xunlei/          # 迅雷网盘
│   │   └── webdav/          # WebDAV通用
│   ├── mediaserver/         # 媒体服务器API客户端
│   │   ├── client.go        # 通用接口
│   │   ├── emby.go          # Emby REST API
│   │   └── jellyfin.go      # Jellyfin REST API
│   ├── downloader/          # 下载客户端抽象层
│   │   ├── client.go        # 下载器接口
│   │   ├── qbittorrent/     # qBittorrent API
│   │   └── transmission/    # Transmission API
│   ├── scraper/             # PT站点刮削器
│   │   ├── site.go          # 站点接口定义
│   │   ├── mteam/           # M-Team
│   │   ├── hdsky/           # HDSky
│   │   ├── ourbits/         # OurBits
│   │   └── ...
│   ├── metadata/            # 元数据刮削
│   │   ├── tmdb.go          # TMDB API
│   │   └── parser.go        # 文件名解析
│   ├── proxy/               # 302代理引擎
│   │   ├── engine.go        # 代理核心
│   │   └── cache.go         # URL缓存
│   └── strm/                # STRM文件生成
│       ├── generator.go     # 生成器
│       └── cleaner.go       # 无效STRM清理
│
├── api/
│   └── openapi.yaml         # OpenAPI 3.0 规范
├── configs/
│   └── config.example.yaml
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yaml
├── scripts/
│   └── build.sh
├── go.mod
└── go.sum
```

## 4. 核心架构 — 三层设计

```
┌─────────────────────────────────────────────────────────────┐
│  ③ 分类规则 (Category Rules)                                 │
│  定义: 什么类型 → 去哪个存储目标                              │
│  电影 → 电影库(网盘)  |  剧集 → 剧集库(本地)  |  ...         │
│  含: 命名规则、目录模板、转移策略(硬链接/移动/复制)           │
├─────────────────────────────────────────────────────────────┤
│  ② 存储目标 (Storage Destinations)                           │
│  定义: 文件最终存放的位置                                     │
│  电影库 → OpenList/Alist:/media/movies (网盘, 开启STRM)      │
│  剧集库 → /nas/disk1/tv        (本地)                        │
│  纪录片 → 115:/docs            (网盘, 开启STRM)              │
│  含: 网盘目标可开启STRM → 配置STRM本地路径/策略              │
├─────────────────────────────────────────────────────────────┤
│  ① 连接管理 (Connections)                                    │
│  定义: 纯粹的"我能连上这个服务"                               │
│ Emby: URL+APIKey | OpenList/Alist: URL+认证 | 115: Cookie | ...│
│  含: 连接测试、状态监控、配额查询                             │
└─────────────────────────────────────────────────────────────┘
```

**数据流闭环**：

```
发现页(聚合搜索) ──→ 选择下载/追更
       │
       ▼
下载器(qBit/Transmission) 下载到本地下载目录
       │
       ▼ 下载完成触发
分类规则 判断媒体类型 → 找到对应存储目标
       │
       ├──→ 目标是本地 → 硬链接/移动/复制到本地目录
       │
       └──→ 目标是网盘 → 上传到网盘目录
              │
              └──→ 开启了STRM？ → 生成STRM到指定本地目录
       │
       ▼
权威 catalog / artifact readiness 提交并生成 content revision
       │
       ├──→ 持久 Job 通知 Emby/Jellyfin 刷新目标 (REST API)
       │
       └──→ device Bearer 长轮询通知 Player ServerDataSource
       │
       ▼
Player 展示新媒体
```

## 5. 连接管理 (Connections)

### 5.1 Emby/Jellyfin 连接

通过 Emby/Jellyfin 原生 REST API 管理：

```go
// pkg/mediaserver/client.go

package mediaserver

type Client interface {
    Probe(ctx context.Context) (ServerInfo, error)
    ListLibraries(ctx context.Context) ([]Library, error)
    RefreshLibrary(ctx context.Context, libraryID string) error
}
```

```go
// pkg/mediaserver/emby.go

type EmbyClient struct {
    baseURL string
    apiKey  string
    client  *http.Client
}

func (c *EmbyClient) TestConnection(ctx context.Context) error {
    resp, err := c.get(ctx, "/System/Info")
    if err != nil {
        return err
    }
    defer resp.Body.Close()
    if resp.StatusCode != 200 {
        return fmt.Errorf("emby connection failed: %d", resp.StatusCode)
    }
    return nil
}

func (c *EmbyClient) RefreshLibrary(ctx context.Context, libraryID string) error {
    _, err := c.post(ctx, fmt.Sprintf("/Items/%s/Refresh", libraryID), nil)
    return err
}
```

**连接配置**：

```yaml
# 连接管理中的 Emby 配置
name: "家庭Emby"
type: emby                    # emby / jellyfin
url: "http://nas:8096"
api_key: "xxxxxxxxxxxxxxx"
# 自动刷新: 转移完成后自动调用 RefreshLibrary
auto_refresh: true
```

### 5.2 网盘/OpenList/Alist/CloudDrive2 连接

```go
// pkg/cloud/driver.go

package cloud

type Driver interface {
    Name() string
    Init(config map[string]string) error
    List(ctx context.Context, path string) ([]*File, error)
    Get(ctx context.Context, path string) (*File, error)
    Upload(ctx context.Context, localPath string, remotePath string) error
    GetDownloadURL(ctx context.Context, path string) (*DownloadURL, error)
    Search(ctx context.Context, keyword string) ([]*File, error)
    Delete(ctx context.Context, path string) error
    IsAlive(ctx context.Context) bool
    GetQuota(ctx context.Context) (*Quota, error)
}

type File struct {
    ID        string    `json:"id"`
    Name      string    `json:"name"`
    Path      string    `json:"path"`
    Size      int64     `json:"size"`
    IsDir     bool      `json:"is_dir"`
    MimeType  string    `json:"mime_type"`
    Hash      string    `json:"hash"`
    CreatedAt time.Time `json:"created_at"`
    UpdatedAt time.Time `json:"updated_at"`
}

type DownloadURL struct {
    URL       string            `json:"url"`
    Headers   map[string]string `json:"headers"`
    ExpiresAt time.Time         `json:"expires_at"`
}
```

**OpenList/Alist 连接配置**：

```yaml
name: "NAS OpenList/Alist"
type: alist
url: "http://nas:5244"
username: "admin"
password: "xxx"
```

**115网盘连接配置**：

```yaml
name: "115网盘"
type: "115"
# 115使用Cookie认证
cookie: "xxxx"
# 115需要代理API（社区维护的115 API服务）
api_proxy: ""
```

### 5.3 连接状态管理

```
┌──────────────────────────────────────────────────────────┐
│ 连接管理                                                  │
├──────────┬──────────┬──────────┬──────────┬──────────────┤
│ 名称     │ 类型     │ 状态     │ 配额     │ 操作         │
├──────────┼──────────┼──────────┼──────────┼──────────────┤
│ 家庭Emby │ Emby     │ ● 在线   │ —        │ 测试 │ 编辑  │
│ NAS OpenList/Alist│ OpenList/Alist │ ● 在线 │ 1.2T/2T │ 测试 │ 编辑 │
│ 115网盘  │ 115      │ ● 在线   │ 8T/15T   │ 测试 │ 编辑  │
│ CloudDrv │ CD2      │ ○ 离线   │ —        │ 测试 │ 编辑  │
└──────────┴──────────┴──────────┴──────────┴──────────────┘
```

## 6. 存储目标 (Storage Destinations)

存储目标定义了"文件最终放在哪里"。每条记录对应一个物理存储位置。

### 6.1 存储目标模型

```go
type StorageDestination struct {
    ID           int64  `json:"id"`
    Name         string `json:"name"`          // 显示名称: "电影库", "剧集库"
    Type         string `json:"type"`          // "local" / "cloud"
    ConnectionID int64  `json:"connection_id"` // 关联的连接 (网盘类型必填)
    RemotePath   string `json:"remote_path"`   // 网盘路径 (网盘类型) 或 本地路径 (本地类型)

    // STRM 配置 (仅网盘类型可开启)
    StrmEnabled    bool   `json:"strm_enabled"`      // 是否开启STRM生成
    StrmOutputPath string `json:"strm_output_path"`  // STRM文件输出目录
    StrmBaseURL    string `json:"strm_base_url"`     // STRM中的代理URL前缀
}
```

### 6.2 存储目标示例

```
┌──────────────────────────────────────────────────────────────────────┐
│ 存储目标管理                                                         │
├──────────┬────────┬──────────┬─────────────────┬─────────────────────┤
│ 名称     │ 类型   │ 关联连接 │ 路径            │ STRM配置            │
├──────────┼────────┼──────────┼─────────────────┼─────────────────────┤
│ 电影库   │ 网盘   │ OpenList/Alist │ /media/movies   │ ● 开启              │
│          │        │          │                 │ 输出: /strm/movies  │
│          │        │          │                 │ 代理: http://s:3000 │
├──────────┼────────┼──────────┼─────────────────┼─────────────────────┤
│ 剧集库   │ 网盘   │ 115      │ /tv             │ ● 开启              │
│          │        │          │                 │ 输出: /strm/tv      │
├──────────┼────────┼──────────┼─────────────────┼─────────────────────┤
│ 纪录片   │ 本地   │ —        │ /nas/disk1/docs │ — (本地无需STRM)    │
├──────────┼────────┼──────────┼─────────────────┼─────────────────────┤
│ 综艺     │ 网盘   │ OpenList/Alist │ /media/variety  │ ○ 关闭              │
└──────────┴────────┴──────────┴─────────────────┴─────────────────────┘
```

### 6.3 STRM 管理器

STRM 管理有独立的管理页面，当前以媒体库 generation 和 manifest 为中心提供真实运行状态；定时周期仍由媒体库扫描设置负责，入库任务继续位于媒体整理页面：

```
┌────────────────────────────────────────────────────────────┐
│ STRM 管理                                                  │
├────────────────────────────────────────────────────────────┤
│                                                            │
│  媒体库运行状态                                             │
│  ┌──────────────────────────────────────────────────────┐  │
│  │ 已应用 / 当前 generation、最新 Run 与细分计数        │  │
│  │ 运行历史、失败重试和 manifest-owned 产物分页         │  │
│  │ 清理预览 + 短时确认令牌，不提供任意裸文件删除         │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                            │
│  同步状态                                                   │
│  ┌──────────┬────────┬────────┬────────┬────────────────┐  │
│  │ 目标     │ 总文件 │ 已同步 │ 待同步 │ 上次同步       │  │
│  ├──────────┼────────┼────────┼────────┼────────────────┤  │
│  │ 电影库   │ 1,234  │ 1,230  │ 4      │ 5分钟前        │  │
│  │ 剧集库   │ 5,678  │ 5,678  │ 0      │ 2小时前        │  │
│  └──────────┴────────┴────────┴────────┴────────────────┘  │
│                                                            │
│  操作: [立即增量刷新] [完整核对] [失败重试] [清理预览]      │
└────────────────────────────────────────────────────────────┘
```

媒体视频扩展固定为 `mp4,mkv,ts,iso,rmvb,avi,mov,mpeg,mpg,wmv,3gp,asf,m4v,flv,m2ts,tp,f4v`。投影伴随文件默认包含不可移除的 `srt,ssa,ass,jpg`，每个媒体库可以追加经过严格校验的小写字母/数字扩展；追加集合进入 generation policy 快照，扫描和 worker 使用同一有效集合。

完整成功且非 partial 的权威扫描会把 scan run ID/kind、generation、投影根 canonical identity 和清理资格写入不可变 policy。产物 worker 在同一事务内完成新 manifest 应用、旧 manifest 失效和 applied generation 推进，然后才执行自动清理。失败、partial、superseded、未知扫描类型或投影根变化都不自动删除。

STRM 增量生成先一次加载当前媒体库/目标类型的 managed manifest 和 generation 级 active signing verifier，再以目标相对路径形成内存 diff 并批量持久化；逐文件租约检查复用预加载的 manifest 与 verifier，不再重复查询签名 key、产物行或解密凭据。现有 STRM 只有在严格验证其 public origin、opaque/library 绑定、HMAC、active manifest、当前 signing key、格式和过期时间后才可复用；离续期窗口尚远时保留原 bytes 与 mtime，并将同路径 provider item 变化只作为 manifest rebind。进入七天续期窗口、签名 key/origin/格式变化、内容损坏或目标缺失时才签发新的 30 天 URL并计为真实更新。v54 仅增加 nullable 到期时间与默认空格式版本，旧 URL按磁盘真实内容惰性回填，不因升级全库重写。

自动与人工清理共用同一个 manifest primitive：持有同库扫描互斥锁，每个文件删除前持久化 `cleanup` claim，并重新校验 generation、root identity、manifest snapshot、ownership、kind/扩展名和 symlink/junction/reparse 边界。自动路径只认当前投影根；投影根更换后，人工预览/确认路径可仅根据每条 artifact owner 的不可变 policy 解析旧根，并把完整根身份集合哈希进确认令牌。只会删除 inactive + managed + `local_projection` 的 STRM/NFO/JPG/字幕/已快照伴随文件，绝不删除 unmanaged 同名文件。删除 manifest 与累计计数同事务提交；Server 中断后可通过 `pending|running|failed` 状态和文件 claim 重放收敛，不回滚已完成产物 generation。

v29 迁移以 additive 列加入 run 清理状态/错误/时间和媒体库最近清理摘要；历史 completed/superseded run 回填为 `skipped`，避免升级后对旧投影发生意外删除。运行历史展示清理状态、时间、计数和安全错误码。

**STRM 生成逻辑**：

```go
// pkg/strm/generator.go

package strm

type Generator struct {
    driver      cloud.Driver
    baseURL     string // Server代理URL前缀
    outputPath  string // STRM输出目录
}

// IncrementalSync 增量同步 — 只处理新增/修改的文件
func (g *Generator) IncrementalSync(ctx context.Context, remotePath string, lastSync time.Time) error {
    files, err := g.listMediaFiles(ctx, remotePath)
    if err != nil {
        return err
    }

    for _, file := range files {
        // 跳过未修改的文件
        if file.UpdatedAt.Before(lastSync) {
            continue
        }

        if err := g.generateOne(file); err != nil {
            log.Warn().Err(err).Str("file", file.Path).Msg("STRM生成失败")
            continue
        }
    }
    return nil
}

// FullSync 完整核对 — 读取完整目录，但只写入实际差异
func (g *Generator) FullSync(ctx context.Context, remotePath string) error {
    files, err := g.listMediaFiles(ctx, remotePath)
    if err != nil {
        return err
    }

    for _, file := range files {
        if g.manifestIsHealthy(file) {
            continue // 保留已有 bytes 与 mtime
        }
        if err := g.generateOne(file); err != nil {
            log.Warn().Err(err).Str("file", file.Path).Msg("STRM生成失败")
            continue
        }
    }
    return nil
}

// CleanInvalid 清理无效STRM — 删除指向不存在文件的STRM
func (g *Generator) CleanInvalid(ctx context.Context) (int, error) {
    cleaned := 0
    err := filepath.Walk(g.outputPath, func(path string, info os.FileInfo, err error) error {
        if filepath.Ext(path) != ".strm" {
            return nil
        }

        content, err := os.ReadFile(path)
        if err != nil {
            return nil
        }
        remotePath := g.parseSTRMPath(string(content))

        // 检查远端文件是否存在
        _, err = g.driver.Get(ctx, remotePath)
        if err != nil {
            os.Remove(path)
            cleaned++
        }
        return nil
    })
    return cleaned, err
}

// generateOne 生成单个STRM文件 + NFO + 海报
func (g *Generator) generateOne(file *cloud.File) error {
    // 解析文件名获取媒体信息
    info := parseMediaFilename(file.Name)

    // 构建本地目录结构
    localDir := g.buildOutputPath(info)
    os.MkdirAll(localDir, 0755)

    // 生成STRM文件 (内容为302代理URL)
    strmURL := fmt.Sprintf("%s/proxy/%s/%s", g.baseURL, g.driver.Name(), strings.TrimPrefix(file.Path, "/"))
    strmPath := filepath.Join(localDir, info.FileName+".strm")
    os.WriteFile(strmPath, []byte(strmURL), 0644)

    return nil
}
```

**生成的目录结构**：

```
/strm/movies/
  Inception (2010)/
    Inception (2010).strm      → http://server:3000/proxy/alist/media/movies/Inception.2010.mkv
    Inception (2010).nfo       → TMDB元数据
    poster.jpg                 → 海报
    fanart.jpg                 → 背景图
    Inception (2010).zh.srt    → 中文字幕(如果有)
```

## 7. 分类规则 (Category Rules)

分类规则定义了"下载完成后，这个文件属于什么类型，应该放到哪个存储目标"。

### 7.1 分类规则模型

```go
type CategoryRule struct {
    ID              int64  `json:"id"`
    Name            string `json:"name"`             // 规则名称: "电影", "国产剧", "纪录片"
    MediaType       string `json:"media_type"`       // "movie" / "tv" / "documentary" / "variety"
    DestinationID   int64  `json:"destination_id"`   // 关联的存储目标
    TransferMode    string `json:"transfer_mode"`    // "move" / "hardlink" / "copy" / "symlink"

    // 目录结构模板
    // 电影: "{title} ({year})/{title} ({year})"
    // 剧集: "{title} ({year})/Season {season:02d}/{title} S{season:02d}E{episode:02d}"
    DirTemplate     string `json:"dir_template"`

    // 命名规则模板
    // 电影: "{title} ({year}) - {resolution}"
    // 剧集: "{title} S{season:02d}E{episode:02d}"
    NamingTemplate  string `json:"naming_template"`

    // 自动匹配规则 (JSON)
    // 用于判断下载的文件属于哪个分类
    MatchRules      string `json:"match_rules"`      // {"category": ["Movie"], "keywords": []}
}
```

### 7.2 分类规则示例

```
┌──────────────────────────────────────────────────────────────────────────┐
│ 分类规则管理                                                             │
├──────────┬────────┬──────────┬──────────┬────────────────────────────────┤
│ 名称     │ 类型   │ 存储目标 │ 转移策略 │ 目录模板                       │
├──────────┼────────┼──────────┼──────────┼────────────────────────────────┤
│ 电影     │ movie  │ 电影库   │ 移动     │ {title} ({year})               │
│ 国产剧   │ tv     │ 剧集库   │ 移动     │ {title} ({year})/Season {S}    │
│ 纪录片   │ doc    │ 纪录片库 │ 硬链接   │ {title} ({year})               │
│ 综艺     │ var    │ 综艺库   │ 移动     │ {title}/Season {S}             │
└──────────┴────────┴──────────┴──────────┴────────────────────────────────┘
```

### 7.3 自动分类匹配

下载完成后，系统根据以下信息自动判断媒体类型：

1. **站点分类** — PT站点返回的种子分类 (Movie/TV/Documentary等)
2. **文件名解析** — parse-torrent-name 解析出 season/episode → 剧集，否则 → 电影
3. **TMDB 查询** — 通过标题查询TMDB，返回的 media_type 确认最终分类

```go
func (s *CategoryService) AutoClassify(torrent *Torrent, parsed *ParsedFilename) *CategoryRule {
    // 1. 优先用站点分类
    if rule := s.matchBySiteCategory(torrent.Category); rule != nil {
        return rule
    }

    // 2. 文件名解析判断
    if parsed.Season > 0 {
        return s.getRuleByMediaType("tv")
    }

    // 3. TMDB 查询确认
    tmdbResult, _ := s.tmdb.Search(parsed.Title, parsed.Year)
    if tmdbResult != nil && tmdbResult.MediaType == "tv" {
        return s.getRuleByMediaType("tv")
    }

    // 4. 默认归为电影
    return s.getRuleByMediaType("movie")
}
```

## 8. 站点管理 (PT Sites)

### 8.1 站点接口

```go
// pkg/scraper/site.go

type Site interface {
    Name() string
    Init(config SiteConfig) error
    Search(ctx context.Context, req *SearchRequest) ([]*Torrent, error)
    GetDetail(ctx context.Context, torrentURL string) (*TorrentDetail, error)
    GetCategories() []Category
}

type SiteConfig struct {
    Cookie    string `json:"cookie"`
    Passkey   string `json:"passkey"`
    UserID    string `json:"user_id"`
    BaseURL   string `json:"base_url"`
    UserAgent string `json:"user_agent"`
}

type SearchRequest struct {
    Keyword   string `json:"keyword"`    // 关键词搜索
    IMDBID    string `json:"imdb_id"`    // IMDB ID搜索
    DoubanID  string `json:"douban_id"`  // 豆瓣ID搜索
    Category  string `json:"category"`   // 分类过滤
    SortBy    string `json:"sort_by"`    // 排序: size/seeders/upload_time
    PageSize  int    `json:"page_size"`
    Page      int    `json:"page"`
}

type Torrent struct {
    SiteName    string    `json:"site_name"`
    Title       string    `json:"title"`
    IMDBID      string    `json:"imdb_id"`
    Size        int64     `json:"size"`
    Seeders     int       `json:"seeders"`
    Leechers    int       `json:"leechers"`
    DownloadURL string    `json:"download_url"`
    DetailURL   string    `json:"detail_url"`
    Category    string    `json:"category"`     // Movie/TV/Documentary
    UploadTime  time.Time `json:"upload_time"`
    Team        string    `json:"team"`          // 制作组
    Resolution  string    `json:"resolution"`    // 2160p/1080p/720p
    Codec       string    `json:"codec"`         // H265/AV1
    Source      string    `json:"source"`        // BluRay/WEB-DL
    Tags        []string  `json:"tags"`          // 标签: 中字, 国语, HDR...
}
```

### 8.2 站点管理 UI

```
┌──────────────────────────────────────────────────────────────┐
│ 站点管理                                                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌──────────┬──────────┬────────┬────────┬────────────────┐  │
│  │ 站点     │ 状态     │ 用户   │ 上传量 │ 操作           │  │
│  ├──────────┼──────────┼────────┼────────┼────────────────┤  │
│  │ M-Team   │ ● 正常   │ VIP    │ 12.5TB │ 测试│编辑│日志 │  │
│  │ HDSky    │ ● 正常   │ PU     │ 3.2TB  │ 测试│编辑│日志 │  │
│  │ OurBits  │ ○ 过期   │ —      │ —      │ 测试│编辑│日志 │  │
│  └──────────┴──────────┴────────┴────────┴────────────────┘  │
│                                                              │
│  [+ 添加站点]  [批量导入]                                     │
└──────────────────────────────────────────────────────────────┘
```

### 8.3 受控页面渲染

公开 BT 站点仍优先使用原生 HTTP/RSS/API。首版只有已登记的 `1337x` 与 `EXT.to` profile 可在管理员显式开启后进入统一 `RenderedFetcher`：Server 只提交 profile 对应的精确 HTTPS/443 官网 URL，限制超时、HTML 大小和最终跳转 host。全局配置的本机 CloakBrowser companion 优先；不可用时才尝试该站点配置的 FlareSolverr。单站失败只形成该站点的安全错误，不扩大搜索范围。

CloakBrowser companion 必须由用户从官方渠道显式安装并接受其许可，OhMyCine 不下载、打包或重新分发其受限浏览器二进制。companion 只允许绑定/连接 loopback。统一渲染请求不含 Cookie/passkey；PT Cookie 始终只在 Server 直连适配器内使用。既有 PT FlareSolverr 配置仅保留无凭据页面渲染兼容，不进入 Cloak 自动路由。

## 9. 下载器管理 (Download Clients)

### 9.1 下载器接口

```go
// pkg/downloader/client.go

type Client interface {
    Test(ctx context.Context) (Health, error)
    Submit(ctx context.Context, req SubmitRequest) (Task, error)
    Get(ctx context.Context, taskID string) (Task, error)
    Cancel(ctx context.Context, taskID string, deleteData bool) error
}

// Pause/Resume、完成清单、做种、分享转存等由独立 capability interface 声明。

type SubmitRequest struct {
    Source   Source // magnet/HTTP(S) URL 或受限内存 torrent bytes
    SavePath string // 由任务入队时快照的统一暂存设置解析
    Tag      string // omc-<download-task-id>
}

type Task struct {
    ID             string
    Status         string
    Progress       *float64 // unknown 使用 nil
    BytesCompleted *int64
    BytesTotal     *int64
    DownloadSpeed  *int64
    UploadSpeed    *int64
    ETASeconds     *int64
    Completed      bool
    Failed         bool
}
```

### 9.2 下载器配置

下载器配置保存在 SQLite `downloaders`，不再以包含明文密码的 YAML 作为运行事实。`base_url` 只允许无 userinfo、path、query、fragment 的 HTTP(S) origin；username/password 分字段加密。qBittorrent 配置只描述连接和能力，API 只返回 `*_configured` 布尔值而不回显凭据。统一暂存目录保存在 singleton `download_settings`，由 `settings.read/update` 控制。发起下载时通过 Server 权威 route preview 显式选择目标 MediaLibrary；手工任务不再把 `0` 解释为“按排序取第一条”，自动任务也必须来自明确的分类/订阅/生活事件默认路由。媒体库负责 Profile、最终路径、转移方式、冲突策略和命名模板，不再引入一层重复的 DownloadRule。

每个新任务会同时快照暂存目录和目标媒体库路由，之后修改全局设置或媒体库都不会重定向在途任务。下载完成并复核真实 manifest 后创建单独的 `transfer` Job；无目标库的历史兼容任务只下载和刮削，不自动写入媒体库。

### 9.3 下载器管理 UI

```
┌──────────────────────────────────────────────────────────────┐
│ 下载器管理                                                   │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌──────────────┬──────────┬──────────┬────────────────────┐  │
│  │ 名称         │ 类型     │ 状态     │ 操作               │  │
│  ├──────────────┼──────────┼──────────┼────────────────────┤  │
│  │ 主下载器     │ qBit     │ ● 在线   │ 测试│编辑│任务列表 │  │
│  │ 备用下载器   │ Trans    │ 规划中   │ 后续 adapter       │  │
│  └──────────────┴──────────┴──────────┴────────────────────┘  │
│                                                              │
│  [+ 添加下载器]                                               │
│                                                              │
│  新建任务: [磁力/URL] [上传种子] [选择下载器] [确认并入队]      │
│  Telemetry: 进度 / 下载速度 / 上传速度 / ETA / 安全错误        │
└──────────────────────────────────────────────────────────────┘
```

## 10. 发现页 (Discovery)

发现页是用户与系统交互的核心页面，聚合多个PT站点的资源。

### 10.1 聚合搜索

```go
// internal/services/discovery.go

type DiscoveryService struct {
    siteMgr    *SiteManager
    tmdb       *TmdbScraper
    downloader *DownloadService
    category   *CategoryService
}

// Search 聚合搜索 — 同时查询所有已配置站点
func (d *DiscoveryService) Search(ctx context.Context, req *SearchRequest) ([]*SearchResult, error) {
    sites := d.siteMgr.GetActiveSites()

    // 并发搜索所有站点
    type siteResult struct {
        siteName string
        torrents []*Torrent
        err      error
    }

    ch := make(chan siteResult, len(sites))
    for _, site := range sites {
        go func(s Site) {
            torrents, err := s.Search(ctx, req)
            ch <- siteResult{s.Name(), torrents, err}
        }(site)
    }

    var allResults []*SearchResult
    for range sites {
        res := <-ch
        if res.err != nil {
            continue
        }
        for _, t := range res.torrents {
            allResults = append(allResults, &SearchResult{
                Torrent:  t,
                SiteName: res.siteName,
            })
        }
    }

    // 自动匹配TMDB元数据
    for _, r := range allResults {
        if r.Torrent.IMDBID != "" {
            r.TMDBInfo, _ = d.tmdb.GetByIMDBID(ctx, r.Torrent.IMDBID)
        } else {
            parsed := parseFilename(r.Torrent.Title)
            r.TMDBInfo, _ = d.tmdb.Search(parsed.Title, parsed.Year)
        }
    }

    // 按相关度排序
    sortResults(allResults, req)

    return allResults, nil
}
```

### 10.2 一键下载

```go
// 一键下载: 选择种子 → 自动分类 → 下载到正确目录
func (d *DiscoveryService) Download(ctx context.Context, userID int64, torrent *Torrent) (*DownloadTask, error) {
    // 1. 自动匹配媒体类型和分类规则
    parsed := parseFilename(torrent.Title)
    rule := d.category.AutoClassify(torrent, parsed)

    // 2. 确定下载目录
    dest, _ := d.category.GetDestination(rule.DestinationID)
    downloadPath := getDownloadPath(dest, rule)

    // 3. 提交到下载器
    task, err := d.downloader.AddTorrent(ctx, &AddRequest{
        TorrentURL: torrent.DownloadURL,
        SavePath:   downloadPath,
        Category:   rule.MediaType,
        Name:       torrent.Title,
    })

    // 4. 记录下载任务 (关联用户ID)
    d.saveDownloadTask(userID, task, torrent, rule)

    return task, nil
}
```

### 10.3 发现页 UI

```
┌──────────────────────────────────────────────────────────────────────────┐
│ 发现页                                                                   │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  搜索: [盗梦空间__________________________] [搜索]  筛选: [全部 ▼]        │
│                                                                          │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │ 盗梦空间 Inception (2010)                                          │  │
│  │ TMDB: 8.8/10 | 科幻/冒险/动作 | 诺兰 | 莱昂纳多                    │  │
│  │ ┌────────────────────────────────────────────────────────────────┐ │  │
│  │ │ 来源   │ 标题                        │ 大小    │ 做种 │ 操作  │ │  │
│  │ ├────────┼─────────────────────────────┼─────────┼──────┼───────┤ │  │
│  │ │ M-Team │ Inception.2010.2160p.UHD... │ 45.2GB  │ 128  │ ⬇下载 │ │  │
│  │ │ HDSky  │ 盗梦空间.2010.BluRay.1080p  │ 12.8GB  │ 56   │ ⬇下载 │ │  │
│  │ │ OurBits│ Inception.2010.1080p.x265   │ 8.5GB   │ 23   │ ⬇下载 │ │  │
│  │ └────────┴─────────────────────────────┴─────────┴──────┴───────┘ │  │
│  │                                                                    │  │
│  │ 星际穿越 Interstellar (2014)                                       │  │
│  │ TMDB: 8.7/10 | 科幻/冒险/剧情 | 诺兰 | 马修·麦康纳                 │  │
│  │ ...                                                                │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                                                          │
│  追更列表:                                                               │
│  ┌──────────┬──────────┬──────────┬──────────┬──────────────────────┐   │
│  │ 剧名     │ 当前进度 │ 站点     │ 下次检查 │ 操作                 │   │
│  ├──────────┼──────────┼──────────┼──────────┼──────────────────────┤   │
│  │ 三体     │ S01E08   │ M-Team   │ 明天3:00 │ [暂停] [编辑] [删除] │   │
│  │ 庆余年2  │ S02E05   │ HDSky    │ 明天3:00 │ [暂停] [编辑] [删除] │   │
│  └──────────┴──────────┴──────────┴──────────┴──────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘
```

### 10.4 追更 (Follow/Subscribe)

追更按实际文件和作品目录核对同名版本。首季标注年份与首播年冲突，或者后续季早于首播年时，按文件重新识别，不直接套用订阅的 TMDB ID。后续季可以使用自己的播出年份。搜索词和结果排序保持原样。

原下载完成后，如果用户取消了入库，且尚未写入媒体、发布入库结果或清理源文件，Server 在确认文件操作结束后释放相关集数。服务启动和追更对账也会处理升级前的旧记录。同一订阅的追更跳过已取消的原选择，继续查找其他资源。仅当用户明确选择重新入库时，才会重新占用该文件清单覆盖的集数。详见[入库恢复接口](../api/import-recovery.md)。

```text
电视剧详情选择一个或多个季
  → 保存版本化 execution snapshot
  → Scheduler / “立即搜索”只入队 follow-search Job
  → Worker 读取该 run 的不可变 snapshot
  → 复验 TMDB 身份、owner 权限及站点/下载器/媒体库引用
  → MediaCoverage 对账 present / missing / future / unknown
  → 只搜索明确已播 missing，Season 0 必须显式选择
  → 共享多语言 identity search + 过滤 + 稳定集合覆盖
  → 逐集 claim + SiteService 私有结果解析
  → DownloadService 幂等提交
  → 既有 Download → Transfer → Import → Notify 流水线
```

`follow_subscriptions` 保存当前 revision、生命周期 revision 和无敏感值策略；`follow_runs` 在入队时复制完整快照，因此普通编辑不会改变已经开始的运行。暂停与恢复都会推进生命周期 revision，即使快速暂停后恢复，旧队列任务也不能复活；旧运行只有在配置与生命周期 revision 均匹配时才能回写订阅最终状态。`follow_subscription_seasons` 通过 `(owner_id, tmdb_id, season_number)` 唯一约束阻止同一用户重复订阅同一季；`follow_episode_claims` 将集号关联到 run、稳定资源指纹和下载任务，避免重启、重试或整季包产生重复提交。暂停或删除不会取消已经提交的下载，但 Worker 在每次外部调用和下载交接前都会重新检查订阅是否仍可执行，并在创建 DownloadTask 的同一写事务内执行最后状态校验，关闭检查与持久化之间的竞态窗口。

过滤和选择顺序是确定性的：先证明作品与季集覆盖，再应用包含/排除、分辨率、编码、来源、发布组、大小、做种和资源年龄；随后优先覆盖更多仍缺集数，再按用户站点顺序、质量偏好、做种数、发布时间和稳定资源指纹裁决。`future` 与 `unknown` 永不下载，其他未知剧集不阻止独立确定的缺集。整包下载保留完整声明的集号边界，分享按实际目录选择精确缺集文件；不能把复合集号简化成首集。无合格候选为可重试 `no_match`；没有明确缺集但仍有覆盖不确定时，本轮保留 `follow_coverage_unknown`，订阅保持 `active` 并按计划复查，不宣称已补齐。身份、权限或配置失败仍按原规则阻止执行。所有公开 API、Job payload、事件和运行摘要都不包含站点凭据、真实下载地址、绝对路径或上游响应体。

## 11. 文件转移引擎 (Transfer Engine)

下载完成后自动触发独立、可恢复的转移流程。当前本地闭环以 MediaLibrary 为路由事实：下载时已经选定目标库并快照配置，转移阶段不再重新猜测目标。扫描器/监听器保持只读，只有 TransferService 能在经过边界校验后写入媒体库根目录。

本地实现支持 `move`、`copy`、`symlink`；115 云端实现支持同一 Connection 内的 `move`、`copy`，两者都复用 `ask`、`overwrite`、`skip`、`rename` 冲突策略。`ask` 会产生 ActionRequest 并释放 worker slot；115 覆盖先把已验证位于目标媒体库根内的冲突项送入回收站，复制结果无法唯一确认时保留数据并失败。成功后递增媒体库 `dirty_generation`，交给并发监听/对账机制刷新索引。跨账号/跨网盘传输、STRM、媒体服务器通知和 hardlink 仍按后续切片接入。

### 11.1 转移引擎

115 multipart 上传复用首次计算的摘要，每隔约五分钟在分片边界重新尝试秒传。未命中或本次检查暂时失败时继续原上传；确认秒传成功后终止原 multipart 会话，不再提交它的完成回调，并沿原目标文件查找流程收尾。此优化不修改离线下载的三十分钟截止策略。

整理版本标签和搜索音频展示复用 DTS 档位识别，保留 DTS-HD MA/HRA，并支持 DTS:X、DTS-HD HR、DTS-ES、DTS 96-24 和 DTS Express；不为此增加 ffprobe 请求或改动作品搜索关键词。

```go
// internal/services/transfer.go

type TransferService struct {
    category   *CategoryService
    metadata   *MetadataService
    strm       *STRMService
    notifier   *NotifyService
}

// OnDownloadComplete 下载完成回调 — 核心转移流程
func (t *TransferService) OnDownloadComplete(ctx context.Context, task *DownloadTask) error {
    // 1. 自动分类
    parsed := parseFilename(task.TorrentName)
    rule := t.category.AutoClassify(task.Torrent, parsed)

    // 2. 查询TMDB元数据
    tmdbInfo, _ := t.metadata.Search(parsed.Title, parsed.Year)

    // 3. 构建目标路径
    dest, _ := t.category.GetDestination(rule.DestinationID)
    targetPath := buildTargetPath(dest, rule, parsed, tmdbInfo)

    // 4. 执行转移 (根据策略)
    var err error
    switch rule.TransferMode {
    case "move":
        err = moveFile(task.SavePath, targetPath)
    case "hardlink":
        err = os.Link(task.SavePath, targetPath)
    case "copy":
        err = copyFile(task.SavePath, targetPath)
    case "symlink":
        err = os.Symlink(task.SavePath, targetPath)
    }
    if err != nil {
        return fmt.Errorf("transfer failed: %w", err)
    }

    // 5. 如果目标是网盘且开启了STRM → 生成STRM
    if dest.Type == "cloud" && dest.StrmEnabled {
        t.strm.GenerateOne(ctx, dest, targetPath)
    }

    // 6. 通知媒体服务器刷新
    t.notifier.RefreshMediaServers(ctx, dest)

    // 7. 通知Player客户端
    title := parsed.Title
    if tmdbInfo != nil {
        title = tmdbInfo.Title
    }
    t.notifier.NotifyPlayer(ctx, &PlayerNotification{
        Type:      "media_added",
        Title:     title,
        MediaType: rule.MediaType,
    })

    return nil
}

// buildTargetPath 构建目标路径
// 电影: /movies/Inception (2010)/Inception (2010).mkv
// 剧集: /tv/三体 (2023)/Season 01/三体 S01E08.mkv
func buildTargetPath(dest *StorageDestination, rule *CategoryRule, parsed *ParsedFilename, tmdb *TmdbResult) string {
    title := parsed.Title
    year := parsed.Year
    if tmdb != nil {
        title = tmdb.Title
        year = tmdb.Year
    }

    dirName := rule.DirTemplate
    dirName = strings.ReplaceAll(dirName, "{title}", title)
    dirName = strings.ReplaceAll(dirName, "{year}", fmt.Sprintf("%d", year))
    dirName = strings.ReplaceAll(dirName, "{season:02d}", fmt.Sprintf("%02d", parsed.Season))

    fileName := rule.NamingTemplate
    fileName = strings.ReplaceAll(fileName, "{title}", title)
    fileName = strings.ReplaceAll(fileName, "{year}", fmt.Sprintf("%d", year))
    fileName = strings.ReplaceAll(fileName, "{season:02d}", fmt.Sprintf("%02d", parsed.Season))
    fileName = strings.ReplaceAll(fileName, "{episode:02d}", fmt.Sprintf("%02d", parsed.Episode))
    fileName = strings.ReplaceAll(fileName, "{resolution}", parsed.Resolution)
    fileName += filepath.Ext(parsed.FileName) // 保留原始扩展名

    return filepath.Join(dest.RemotePath, dirName, fileName)
}
```

### 11.2 转移流程图

```
下载完成
  │
  ▼
自动分类 (站点分类 + 文件名解析 + TMDB查询)
  │
  ▼
查询TMDB元数据 (标题、年份、海报、简介)
  │
  ▼
构建目标路径 (根据分类规则的模板)
  │
  ▼
执行转移策略
  │
  ├── move (默认) ──→ 移动文件到目标目录
  │                    原下载目录清空
  │
  ├── hardlink ──→ 创建硬链接
  │                 保留原文件 (保种需求)
  │
  ├── copy ──→ 复制文件
  │             保留原文件
  │
  └── symlink ──→ 创建软链接
  │
  ▼
目标是网盘 + 开启STRM？
  │
  ├── 是 → 生成STRM文件到指定目录 + NFO + 海报
  │
  └── 否 → 跳过
  │
  ▼
通知 Emby/Jellyfin 刷新媒体库 (REST API)
  │
  ▼
通知 Player 客户端 (WebSocket)
```

## 12. 302代理引擎 (302 Proxy)

播放网盘上的STRM文件时，302代理将请求重定向到云盘CDN：

115 的签名 STRM 默认采用有界双设备策略：第一台活跃设备使用原文件 pickcode，第二台在 OhMyCine 专属临时目录创建一个短命副本并使用副本 pickcode，第三台返回明确的并发上限。设备路由键只保存 `Remote IP + User-Agent` 的 SHA-256，不保存原始值。副本 lease 持久化以支持崩溃恢复；直链签发后只将该 lease 持有的精确目录送入回收站，再使用可选的 AES-GCM 回收站安全码按同一 item ID 永久删除。自动流程永不以空 ID 清空用户整个 115 回收站，安全码缺失或错误时保留待清理事实并指数退避重试。

账号连接还可由管理员单独启用“定时自动清空整个 115 回收站”。该策略默认关闭，属于 Connection 而不是 Storage；多个媒体库/数据源复用同一账号时只调度一份任务。配置复用同一 AES-GCM 操作密码密文，使用 5 段 Cron（默认 `0 */7 * * *`），首次启用必须在管理端确认不可恢复风险。持久队列 payload 只保存 Connection ID 和 revision，Worker 执行前重读并复核 provider、连接状态、策略、revision 和密码，再通过独立的 `RecycleBinCleaner` 调用 115 全量清理接口；它不复用精确 item purger，也不提供“立即清空”接口。

```go
// pkg/proxy/engine.go

type Engine struct {
    drivers map[string]cloud.Driver
    cache   *URLCache
    logger  *zerolog.Logger
}

func (e *Engine) HandlePlayback(w http.ResponseWriter, r *http.Request) {
    driverName, filePath := parsePlaybackPath(r.URL.Path)

    driver, ok := e.drivers[driverName]
    if !ok {
        http.Error(w, "Driver not found", http.StatusNotFound)
        return
    }

    // 检查缓存
    cacheKey := driverName + ":" + filePath
    if cached, ok := e.cache.Get(cacheKey); ok {
        http.Redirect(w, r, cached.URL, http.StatusFound)
        return
    }

    // 获取真实下载URL
    downloadURL, err := driver.GetDownloadURL(r.Context(), filePath)
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }

    // 缓存URL
    e.cache.Set(cacheKey, downloadURL, downloadURL.ExpiresAt)

    // 302重定向
    for key, value := range downloadURL.Headers {
        w.Header().Set(key, value)
    }
    http.Redirect(w, r, downloadURL.URL, http.StatusFound)
}
```

**302播放流程**：

```
Emby/Jellyfin 扫描STRM库
  │
  ▼ 播放请求
GET /proxy/alist/media/movies/Inception.2010.mkv
  │
  ▼
OhMyCine Server (302 Proxy)
  │ 1. 查找alist驱动
  │ 2. 调用 GetDownloadURL()
  │ 3. 获取真实CDN URL
  │ 4. 缓存URL
  │
  ▼ HTTP 302 Found
  Location: https://cdn.example.com/real-url?token=xxx
  │
  ▼
客户端直接从CDN串流 (不经Server，零带宽消耗)
```

## 13. 用户管理

### 13.1 用户与 RBAC 模型

首版已经采用关系型 RBAC，不再使用 `users.role + permissions JSON 页面列表`：

```text
users ──< user_roles >── roles ──< role_permissions >── permissions
  │
  └──< sessions
```

- `users` 保存规范化唯一用户名、bcrypt 密码哈希、状态、唯一 owner 标记和 `authz_version`。
- `roles` 分为受保护的系统角色和可编辑/停用的自定义角色。
- `permissions.code` 是稳定安全契约，格式为 `<resource>.<action>`；由代码内 canonical catalog 维护，管理员不能创建任意权限码。
- 用户可分配多个角色，有效权限是所有 active 角色 allow 集合的并集；首版不支持 deny、继承、ABAC 或资源实例 ACL。
- 浏览器 Cookie 中只保存高熵随机 session token，数据库只保存 SHA-256 哈希及 idle/absolute 过期、撤销状态。

### 13.2 权限设计

- `administrator`：受保护系统角色，授权器把它解析为完整 permission catalog。
- `operator`：面向后续连接、目标、STRM Run 和媒体服务器刷新，不含用户/角色/秘密导出权限。
- `viewer`：只读状态与后续脱敏业务摘要。
- `normal_user`（正常用户）：受保护、启用的系统模板，提供媒体库读取、发现搜索、创建下载和追更、查看及控制自己任务的 13 项权限，不含库、用户或系统设置管理。资源名单和直接拒绝仍限制实际访问；不自动分配给已有用户，普通启动保留独立的自定义 `user` 角色。
- 自定义角色：只能组合 canonical permission code；非系统管理员只能授予自己已经拥有的权限，阻止委派式权限提升。
- Router route meta、导航、按钮和 Gin API 使用相同 permission code。例如用户页面和 `GET /api/v1/users` 都要求 `users.read`，创建按钮和 `POST /api/v1/users` 都要求 `users.create`。
- owner 不能被删除、停用或失去 `administrator`；所有用户/角色写操作在事务内校验变更后仍存在有效管理员。
- 首版禁止账户修改自己的角色、停用或删除自己，避免误锁死。普通用户任务的 own/all 数据范围在业务 API 实现时继续由 service policy 强制执行。

### 13.3 用户管理 UI

```
┌──────────────────────────────────────────────────────────────────┐
│ 用户管理                                                         │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────┬────────┬──────────────────────────┬──────────────┐ │
│  │ 用户名   │ 角色   │ 可访问页面               │ 操作         │ │
│  ├──────────┼────────┼──────────────────────────┼──────────────┤ │
│  │ admin    │ 管理员 │ 全部                     │ 编辑         │ │
│  │ 张三     │ 用户   │ 发现页,媒体库,设置       │ 编辑│删除    │ │
│  │ 李四     │ 用户   │ 媒体库                   │ 编辑│删除    │ │
│  └──────────┴────────┴──────────────────────────┴──────────────┘ │
│                                                                  │
│  [+ 添加用户]                                                    │
└──────────────────────────────────────────────────────────────────┘
```

## 14. 文件管理

文件管理页面让用户浏览和管理各个连接中的文件。

```
┌──────────────────────────────────────────────────────────────────┐
│ 文件管理                                                         │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│  数据源: [OpenList/Alist ▼]                                      │
│                                                                  │
│  /media/movies/                                                  │
│  ├── Inception (2010)/                                           │
│  │   ├── Inception.2010.2160p.UHD.BluRay.x265.mkv  45.2GB      │
│  │   ├── Inception.2010.zh.srt                      128KB      │
│  │   └── poster.jpg                             2.1MB          │
│  ├── Interstellar (2014)/                                        │
│  │   └── ...                                                    │
│  └── ...                                                         │
│                                                                  │
│  操作: [上传] [新建文件夹] [刷新] [返回上级]                      │
└──────────────────────────────────────────────────────────────────┘
```

## 15. 系统设置

### 15.1 设置页面结构

```
┌──────────────────────────────────────────────────────────────────┐
│ 设置                                                             │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│  基础设置                                                        │
│  ├─ 服务器: 端口/主机/HTTPS                                      │
│  ├─ 数据库: SQLite (默认；PostgreSQL 为未来可选部署)              │
│  └─ 日志: 级别/路径/轮转                                         │
│                                                                  │
│  元数据                                                          │
│  ├─ TMDB API Key: [________________________]                     │
│  ├─ 语言偏好: [中文 ▼]                                           │
│  └─ 图片质量: [原始 ▼]                                           │
│                                                                  │
│  AI 助手                                                         │
│  ├─ Provider: [OpenAI ▼]                                         │
│  ├─ API Key: [________________________]                          │
│  ├─ Model: [gpt-4o ▼]                                           │
│  └─ Base URL: [https://api.openai.com] (可选自定义)              │
│                                                                  │
│  302代理                                                         │
│  ├─ 监听端口: [3000]                                             │
│  ├─ URL缓存时间: [30分钟]                                        │
│  └─ CORS: [✓] 启用                                              │
│                                                                  │
│  [保存设置]                                                      │
└──────────────────────────────────────────────────────────────────┘
```

### 15.2 Server 安全更新

系统设置页为具备 `system.admin` 的管理员提供独立 Server 更新面板。状态接口显示 linker 注入的当前版本/commit、Beta 或 Stable 通道、最新版本、上次检查时间、运行阶段和安全错误码；开发构建明确显示 `dev`，不能伪装成可比较的正式版本。Beta 从官方 prerelease 与正式 Release 中选择最新版本，Stable 只接受正式 Release；Stable 暂无版本时不回退到 Beta。

更新源固定为 `yuanjing-hash/OhMyCine-Server`，平台资产名由严格的 `server-vX.Y.Z` 与 `windows|linux/amd64` 契约决定。Server 在有界 HTTPS/GitHub 主机范围内下载归档和 `SHA256SUMS.txt`，校验目标资产唯一 SHA-256，并从拒绝绝对路径、`..`、链接、重复目标和超限内容的归档中只提取 Server 二进制。状态、计划、staging 和旧二进制备份全部位于当前 runtime 的 `updates/`；更新器只替换当前可执行文件，数据库、配置、凭据、插件、缓存、日志及媒体目录都不进入替换集合。

Windows 与 Linux 都由 staging 中的新二进制以内部 helper 模式等待旧 PID 退出后执行备份、替换、重启和 loopback health 检查。新版本启动或健康检查失败时，helper 停止失败进程、恢复旧二进制并重启旧版本；状态必须明确落到 `failed` 或 `rolled_back`，不能返回假成功。容器、`OMC_UPDATE_MODE=managed`、不支持的平台和不可替换/只读安装显示“由部署方式管理”，保留检查能力但禁用安装，不调用 Docker、systemd、包管理器或 Git。

## 16. REST API 设计

### 16.1 API 端点总览

```yaml
# ====== 认证 ======
GET    /api/v1/setup/status                  # 首次设置/安全恢复状态
POST   /api/v1/setup/owner                   # 仅无用户时创建唯一 owner
POST   /api/v1/auth/login                    # 登录并设置 opaque HttpOnly Cookie
POST   /api/v1/auth/logout                   # 登出
GET    /api/v1/auth/me                       # 当前用户信息
GET    /api/v1/auth/csrf                     # 获取 session-bound CSRF token

# ====== 连接管理 ======
GET    /api/v1/connections                   # 连接列表
POST   /api/v1/connections                   # 添加连接
PUT    /api/v1/connections/{id}              # 更新连接
DELETE /api/v1/connections/{id}              # 删除连接
POST   /api/v1/connections/{id}/test         # 测试连接
GET    /api/v1/connections/{id}/quota        # 获取配额 (网盘)

# ====== 存储目标 ======
GET    /api/v1/destinations                  # 存储目标列表
POST   /api/v1/destinations                  # 添加存储目标
PUT    /api/v1/destinations/{id}             # 更新存储目标
DELETE /api/v1/destinations/{id}             # 删除存储目标

# ====== 分类规则 ======
GET    /api/v1/categories                    # 分类规则列表
POST   /api/v1/categories                    # 添加分类规则
PUT    /api/v1/categories/{id}              # 更新分类规则
DELETE /api/v1/categories/{id}              # 删除分类规则

# ====== 站点管理 ======
GET    /api/v1/sites                         # 站点列表
POST   /api/v1/sites                         # 添加站点
PUT    /api/v1/sites/{id}                    # 更新站点
DELETE /api/v1/sites/{id}                    # 删除站点
POST   /api/v1/sites/{id}/test               # 测试站点连接
GET    /api/v1/sites/{id}/categories         # 获取站点分类

# ====== 下载器管理 ======
GET    /api/v1/downloaders/options           # 当前用户可使用的启用下载器（安全选项）
GET    /api/v1/downloaders                   # 下载器配置管理列表（downloaders.read）
POST   /api/v1/downloaders                   # 添加下载器
PATCH  /api/v1/downloaders/{id}             # 更新下载器/凭据
DELETE /api/v1/downloaders/{id}             # 删除无活跃任务引用的配置
POST   /api/v1/downloaders/{id}/test        # 测试下载器连接
GET    /api/v1/downloads                     # owner/all 范围下载事实
POST   /api/v1/downloads                     # 提交 magnet/URL/torrent

# ====== 发现页 ======
POST   /api/v1/discovery/search              # 聚合搜索
POST   /api/v1/discovery/download            # 一键下载
GET    /api/v1/discovery/trending            # 热门资源
GET    /api/v1/discovery/latest              # 最新资源

# ====== 追更 ======
GET    /api/v1/follows/defaults              # 当前媒体身份的安全表单默认值和覆盖率
GET    /api/v1/follows                       # 追更列表 (用户隔离)
POST   /api/v1/follows                       # 创建追更
GET    /api/v1/follows/{id}                  # 追更详情
PUT    /api/v1/follows/{id}                  # 更新追更
DELETE /api/v1/follows/{id}                  # 删除追更
POST   /api/v1/follows/{id}/pause            # 暂停追更
POST   /api/v1/follows/{id}/resume           # 恢复追更
POST   /api/v1/follows/{id}/search            # 入队立即搜索
GET    /api/v1/follows/{id}/runs             # 安全运行记录

# ====== 下载任务 ======
GET    /api/v1/downloads                     # 下载任务列表 (用户隔离)
POST   /api/v1/downloads                     # 添加下载任务
GET    /api/v1/downloads/{id}                # 任务详情
DELETE /api/v1/downloads/{id}                # 删除任务
POST   /api/v1/downloads/{id}/pause          # 暂停
POST   /api/v1/downloads/{id}/resume         # 恢复

# ====== 转移任务 ======
GET    /api/v1/transfers                     # 转移任务列表
GET    /api/v1/transfers/{id}                # 转移任务详情
DELETE /api/v1/transfers/{id}                # 删除终态整理记录，不删除真实文件
POST   /api/v1/jobs/{transferJobID}/retry     # 仅重试失败的转移 Job

# ====== STRM管理 ======
GET    /api/v1/strm/status                   # STRM同步状态
POST   /api/v1/strm/sync/incremental         # 立即增量同步
POST   /api/v1/strm/sync/full                # 手动完整核对，只执行实际差异
POST   /api/v1/strm/clean                    # 清理无效STRM
GET    /api/v1/strm/config                   # STRM定时任务配置
PUT    /api/v1/strm/config                   # 更新STRM定时任务配置

# ====== 302代理 (非REST，播放用) ======
GET    /proxy/{driver}/{path...}             # 302重定向播放

# ====== 元数据 ======
POST   /api/v1/metadata/search               # 搜索元数据
POST   /api/v1/metadata/match                # 自动匹配
GET    /api/v1/metadata/{tmdb_id}            # 获取元数据

# ====== 媒体库 ======
GET    /api/v1/media-libraries                         # 媒体库列表
GET    /api/v1/media-libraries/{id}                    # 媒体库详情
POST   /api/v1/media-libraries/{id}/scan               # 立即扫描
GET    /api/v1/media-libraries/{id}/entries            # 文件事实分页
GET    /api/v1/media-libraries/{id}/catalog            # 作品聚合分页
POST   /api/v1/media-libraries/{id}/catalog/{work}/entries/{entry}/upgrade-preview
GET    /api/v1/media-upgrades/{upgrade}                # 精确版本洗版状态
POST   /api/v1/media-upgrades/{upgrade}/submit         # 新版就绪后回收指定旧版
GET    /api/v1/media-libraries/{id}/runs               # 扫描记录
GET    /api/v1/media-libraries/{id}/provider-events?page=1 # 暂停自动处理的通知，固定每页 50 条
GET    /api/v1/media-libraries/{id}/recognitions       # 识别单元分页
POST   /api/v1/media-libraries/{id}/recognitions/{token}/retry
GET    /api/v1/media-libraries/{id}/recognitions/{token}/tmdb-candidates
PUT    /api/v1/media-libraries/{id}/recognitions/{token}/override
DELETE /api/v1/media-libraries/{id}/recognitions/{token}/override

# ====== 文件管理 ======
GET    /api/v1/files/{connection_id}/list    # 浏览文件
POST   /api/v1/files/{connection_id}/upload  # 上传文件
DELETE /api/v1/files/{connection_id}/delete  # 删除文件

# ====== 用户管理 ======
GET    /api/v1/users                         # users.read
PUT    /api/v1/users/order                   # users.read + users.update，按 ids 保存账户顺序，Owner 固定首位
POST   /api/v1/users                         # users.create
PATCH  /api/v1/users/{id}                    # users.update
POST   /api/v1/users/{id}/disable            # users.disable
POST   /api/v1/users/{id}/enable             # users.update
POST   /api/v1/users/{id}/reset-password     # users.update
PUT    /api/v1/users/{id}/roles              # roles.assign
DELETE /api/v1/users/{id}                    # users.delete

# ====== 角色、权限与审计 ======
GET    /api/v1/roles                         # roles.read
POST   /api/v1/roles                         # roles.create
PATCH  /api/v1/roles/{id}                    # roles.update
PUT    /api/v1/roles/{id}/permissions        # roles.update
DELETE /api/v1/roles/{id}                    # roles.delete
GET    /api/v1/permissions                   # roles.read
GET    /api/v1/audit                         # audit.read

# ====== 系统设置 ======
GET    /api/v1/settings/follows              # settings.read；新订阅字幕默认值及revision
PATCH  /api/v1/settings/follows              # settings.update；revision CAS，不改既有订阅
GET    /api/v1/settings                      # 获取设置
PUT    /api/v1/settings                      # 更新设置
GET    /api/v1/settings/metadata             # 元数据设置（凭据来源与非敏感路由）
PATCH  /api/v1/settings/metadata             # 加密保存/清除显式类型的 TMDB 凭据
POST   /api/v1/settings/metadata/test        # 使用有效凭据和当前 API 路由测试
POST   /api/v1/settings/metadata/test-token  # 候选 API Key/Read Token 测试成功后 CAS 保存
POST   /api/v1/settings/metadata/test-api    # 测试成功后启用 API HTTPS 前缀
POST   /api/v1/settings/metadata/test-image  # 测试成功后启用图片 HTTPS 前缀
GET    /api/v1/system/update                 # system.admin；当前版本、通道与安全更新状态
POST   /api/v1/system/update/check           # system.admin；检查固定官方 Server Release
PATCH  /api/v1/system/update/settings        # system.admin；CAS 更新 beta/stable 通道
POST   /api/v1/system/update/install         # system.admin；校验、替换、重启、健康检查与回滚

# ====== Player 图片（独立 device Bearer，不能使用管理端 Cookie） ======
GET    /api/v1/player/discovery/images/{provider}/{token} # discovery.read 或 media_libraries.read
GET    /api/v1/player/artwork/{opaque}                    # media_libraries.read，在线插件图片

# ====== 配置同步 (Player ↔ Server) ======
POST   /api/v1/sync/push                     # Player推送数据源配置
GET    /api/v1/sync/pull                     # Player拉取Server配置
GET    /api/v1/sync/status                   # 同步状态

# ====== WebSocket ======
WS     /ws/events                            # 实时事件推送
```

#### Player 同目录外挂字幕

具备媒体库读取权限的 Player 可从 bootstrap 的 `player_sidecar_subtitles_v1` 能力判断支持情况。播放已选版本时单独调用 `GET /api/v1/player/media-entries/:id/subtitles`。响应采用标准信封，`data.version` 为 1，`data.subtitles` 为数组。每项包含 `id`（64 位小写十六进制）、`title`（文件名）、`format`（不含点的小写扩展名）和可选的 `language`。当前对 115 文件实时列出同目录字幕，按视频名、语言和强制字幕等标签匹配。手工添加后可重新获取，无需全库扫描。其他物理数据源返回空数组。字幕列表独立于视频预检和播放。

选中后请求 `GET /api/v1/player/media-entries/:id/subtitles/:track`，其中 `track` 为字幕 ID、点和格式，例如 `<id>.srt`。成功时直接返回字幕字节。VobSub 配对文件只列出一项 `idx`，用同一 ID 分别请求 `.idx`、`.sub`。单独的文本 `.sub` 可直接选择。普通字幕上限 12 MiB，`.sup`、`.mks` 和 VobSub 配对中的 `.sub` 上限 128 MiB。文件变化后重新请求列表。

#### Player 图片响应契约

| 响应位置 | 图片字段 | 来源与访问路径 |
| --- | --- | --- |
| catalog 作品、手工/自动合集 | `poster_url`、`backdrop_url` | Server 根据安全 TMDB 图片身份提供 `/api/v1/player/discovery/images/tmdb/{token}` |
| catalog 详情 | `still_urls`（最多 8 张）、`people[].profile_url` | 同上；无安全图片身份时省略或返回空值 |
| catalog 播放版本 | `poster_url`、`backdrop_url`、`still_url`、`episode_still_url` | 同上；集剧照来自对应季集快照，版本海报/背景沿用作品图片 |
| Server 观看历史 | `poster_url`、`backdrop_url`、`episode_still_url` | Server 使用权威图片身份重建，不信任客户端提交的图片 URL |
| 在线插件导航、feed、搜索、详情、历史 | `posterUrl`、`backdropUrl` 等插件图片字段 | Server 将获准的 HTTPS 上游地址换成 `/api/v1/player/artwork/{opaque}`；无权限或不安全时删除该图片字段 |

这些地址是相对 Server origin 的受保护引用。Player 通过原生请求带 device Bearer 获取，不向 TMDB 或插件图片域名直连；Emby/Jellyfin 的图片仍由对应媒体服务器提供。浏览器管理端继续使用 Cookie 认证的 `/api/v1/discovery/images/{provider}/{token}`。插件图片引用由当前运行时短期保管，过期或 Server 重启后客户端应刷新媒体 DTO；缓存图片副本可供离线展示。图片代理限制上游网络权限、公共 IP、跳转、MIME、魔数与 5 MiB 响应大小，不向 Player 暴露原始 URL、查询令牌或请求 Header。插件媒体库卡片的现有封面资源路径不受此 DTO 转换影响。

### 16.2 WebSocket 事件

```json
// 下载进度
{"type": "download.progress", "data": {"task_id": "xxx", "progress": 45.2, "speed": "12MB/s"}}

// 下载完成
{"type": "download.completed", "data": {"task_id": "xxx", "title": "Inception"}}

// 转移进度
{"type": "transfer.progress", "data": {"task_id": "xxx", "progress": 80.0}}

// 转移完成
{"type": "transfer.completed", "data": {"title": "Inception", "destination": "电影库"}}

// STRM同步进度
{"type": "strm.progress", "data": {"total": 1000, "current": 567}}

// 新媒体入库
{"type": "media.added", "data": {"id": "xxx", "title": "Inception", "type": "movie"}}

// 追更发现新集
{"type": "follow.new_episode", "data": {"title": "三体", "episode": "S01E09"}}

// 站点状态变化
{"type": "site.status_changed", "data": {"site": "mteam", "status": "connected"}}
```

## 17. 数据库设计

```sql
-- ========================================
-- 连接管理
-- ========================================

CREATE TABLE connections (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,                    -- 显示名称
    type        TEXT NOT NULL,                    -- emby/jellyfin/alist/clouddrive2/115/quark/...
    config      TEXT NOT NULL,                    -- JSON配置 (加密存储认证信息)
    status      TEXT DEFAULT 'unknown',           -- online/offline/error
    quota_total INTEGER DEFAULT 0,
    quota_used  INTEGER DEFAULT 0,
    last_check  DATETIME,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- ========================================
-- 存储目标
-- ========================================

CREATE TABLE storage_destinations (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    name             TEXT NOT NULL,               -- "电影库", "剧集库"
    type             TEXT NOT NULL,               -- "local" / "cloud"
    connection_id    INTEGER,                     -- 关联的连接 (网盘类型必填)
    remote_path      TEXT NOT NULL,               -- 网盘路径或本地路径
    strm_enabled     BOOLEAN DEFAULT false,       -- 是否开启STRM生成
    strm_output_path TEXT,                         -- STRM文件输出目录
    strm_base_url    TEXT,                         -- STRM代理URL前缀
    created_at       DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (connection_id) REFERENCES connections(id)
);

-- ========================================
-- 分类规则
-- ========================================

CREATE TABLE category_rules (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,                -- "电影", "国产剧"
    media_type      TEXT NOT NULL,                -- "movie"/"tv"/"documentary"/"variety"
    destination_id  INTEGER NOT NULL,             -- 关联的存储目标
    transfer_mode   TEXT DEFAULT 'move',          -- "move"/"hardlink"/"copy"/"symlink"
    dir_template    TEXT NOT NULL,                -- 目录模板
    naming_template TEXT NOT NULL,                -- 命名模板
    match_rules     TEXT,                         -- JSON: 自动匹配规则
    sort_order      INTEGER DEFAULT 0,            -- 排序 (匹配时从前往后)
    created_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (destination_id) REFERENCES storage_destinations(id)
);

-- ========================================
-- PT站点
-- ========================================

CREATE TABLE sites (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,
    site_type   TEXT NOT NULL,                    -- 站点标识: mteam/hdsky/ourbits/...
    config      TEXT NOT NULL,                    -- JSON: Cookie/Passkey等 (加密)
    status      TEXT DEFAULT 'unknown',           -- online/offline/expired
    user_info   TEXT,                             -- JSON: 用户等级/上传量等
    last_check  DATETIME,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- ========================================
-- 下载器
-- ========================================

CREATE TABLE downloaders (
    id                  TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    type                TEXT NOT NULL,             -- fake/qbittorrent；Transmission 后续
    base_url            TEXT NOT NULL,
    username_ciphertext TEXT NOT NULL,
    password_ciphertext TEXT NOT NULL,
    storage_id          INTEGER,                   -- v7 legacy compatibility; v8 后不再读写
    capabilities_json   TEXT NOT NULL,
    last_health_status  TEXT NOT NULL DEFAULT 'unknown',
    created_at          DATETIME NOT NULL,
    updated_at          DATETIME NOT NULL
);

CREATE TABLE download_settings (
    id            INTEGER PRIMARY KEY CHECK(id = 1),
    storage_id    INTEGER,
    relative_path TEXT NOT NULL DEFAULT '/',
    revision      INTEGER NOT NULL DEFAULT 1,
    created_at    DATETIME NOT NULL,
    updated_at    DATETIME NOT NULL,
    FOREIGN KEY (storage_id) REFERENCES storages(id) ON DELETE RESTRICT
);

-- ========================================
-- 下载任务
-- ========================================

CREATE TABLE download_tasks (
    id                TEXT PRIMARY KEY,
    owner_id          INTEGER NOT NULL,
    job_id            TEXT NOT NULL UNIQUE,
    downloader_id     TEXT,
    source_ciphertext TEXT NOT NULL,               -- magnet/URL/torrent 加密 envelope
    staging_absolute_path TEXT NOT NULL DEFAULT '',-- 新任务入队时快照，不进入公开 DTO
    staging_storage_id INTEGER,                    -- 旧任务兼容 fallback
    staging_relative_path TEXT NOT NULL DEFAULT '',-- 旧任务兼容 fallback
    provider_task_id  TEXT NOT NULL DEFAULT '',
    phase             TEXT NOT NULL,
    progress          REAL,                        -- unknown 保持 NULL
    bytes_completed   INTEGER,
    bytes_total       INTEGER,
    download_speed    INTEGER,
    upload_speed      INTEGER,
    eta_seconds       INTEGER,
    created_at        DATETIME NOT NULL,
    updated_at        DATETIME NOT NULL,
    FOREIGN KEY (owner_id) REFERENCES users(id),
    FOREIGN KEY (job_id) REFERENCES jobs(id),
    FOREIGN KEY (downloader_id) REFERENCES downloaders(id) ON DELETE SET NULL
);

-- ========================================
-- 转移任务
-- ========================================

CREATE TABLE transfer_tasks (
    id                TEXT PRIMARY KEY,
    owner_id          INTEGER NOT NULL,
    job_id            TEXT NOT NULL UNIQUE,
    download_task_id  TEXT NOT NULL UNIQUE,
    library_id        INTEGER NOT NULL,
    library_name      TEXT NOT NULL,
    manifest_json     TEXT NOT NULL,               -- 私有 provider-relative 清单，永不直接序列化
    plan_summary_json TEXT NOT NULL DEFAULT '',    -- 有界、再次校验的目标相对结果摘要
    phase             TEXT NOT NULL,
    processed_files   INTEGER NOT NULL DEFAULT 0,
    total_files       INTEGER NOT NULL DEFAULT 0,
    last_error_code   TEXT NOT NULL DEFAULT '',
    created_at        DATETIME NOT NULL,
    updated_at        DATETIME NOT NULL,
    finished_at       DATETIME,
    FOREIGN KEY (owner_id) REFERENCES users(id) ON DELETE RESTRICT,
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE,
    FOREIGN KEY (download_task_id) REFERENCES download_tasks(id) ON DELETE CASCADE
);

-- ========================================
-- 追更任务
-- ========================================

follow_subscriptions
  id / owner_id / tmdb_id / title / year / poster_ref
  status active|paused|completed|blocked
  revision / lifecycle_revision / execution_snapshot_json
  progress_target / progress_present / progress_missing
  last_run_id / last_run_at / next_run_at / safe last_error

follow_subscription_seasons
  PRIMARY KEY(subscription_id, season_number)
  UNIQUE(owner_id, tmdb_id, season_number)

follow_runs
  subscription_id / owner_id / subscription_revision / lifecycle_revision / job_id
  execution_snapshot_json / missing_snapshot_json
  trigger / status / safe filter summary / safe error / timestamps

follow_episode_claims
  PRIMARY KEY(subscription_id, season_number, episode_number)
  state / run_id / download_task_id / resource_fingerprint / updated_at

-- ========================================
-- 媒体库
-- ========================================

CREATE TABLE media (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    title           TEXT NOT NULL,
    original_title  TEXT,
    year            INTEGER,
    type            TEXT NOT NULL,                -- movie/series/episode
    imdb_id         TEXT,
    tmdb_id         INTEGER,
    douban_id       TEXT,
    overview        TEXT,
    rating          REAL,
    genres          TEXT,                         -- JSON数组
    directors       TEXT,                         -- JSON数组
    cast_list       TEXT,                         -- JSON数组
    poster_url      TEXT,
    fanart_url      TEXT,
    local_path      TEXT,                         -- 本地文件路径 (转移后的目标路径)
    strm_path       TEXT,                         -- STRM文件路径 (网盘类型)
    cloud_path      TEXT,                         -- 云盘原始路径
    destination_id  INTEGER,                      -- 关联的存储目标
    status          TEXT DEFAULT 'active',
    created_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (destination_id) REFERENCES storage_destinations(id)
);

-- ========================================
-- 用户
-- ========================================

-- 实际实现使用显式 schema_migrations 维护以下认证/RBAC表：
-- users, roles, permissions, user_roles, role_permissions, sessions, audit_logs。
-- 完整约束以 internal/database/migrations.go 为准，包括唯一 owner 部分索引、
-- 复合主键、外键、session 过期/撤销索引和审计索引。

-- ========================================
-- STRM定时任务配置
-- ========================================

CREATE TABLE strm_schedules (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    destination_id  INTEGER NOT NULL,
    incremental_cron TEXT DEFAULT '*/30 * * * *', -- 增量同步频率
    full_cron       TEXT DEFAULT '0 3 * * *',     -- 全量扫描频率
    clean_cron      TEXT DEFAULT '0 4 * * 0',     -- 无效清理频率 (每周日)
    last_incremental DATETIME,
    last_full       DATETIME,
    last_clean      DATETIME,
    created_at      DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (destination_id) REFERENCES storage_destinations(id)
);

-- ========================================
-- 搜索历史
-- ========================================

CREATE TABLE search_history (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id     INTEGER,
    keyword     TEXT NOT NULL,
    results     INTEGER DEFAULT 0,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(id)
);

-- ========================================
-- 系统设置
-- ========================================

CREATE TABLE settings (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL,
    updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

## 18. 通用插件平台

Server 插件系统按可组合 capability 扩展，而不是把插件限制成“站点适配器”这一种类型。Bilibili 是首个真实参考插件。元数据、通知、下载器、云盘/存储、媒体服务器、事件/调度、识别分类命名和声明式 UI 均通过稳定宿主协议扩展；其中涉及存储、文件、队列和凭据的通用动作必须由 Server 内置服务完成，不向插件下放原始能力。

```text
Hub/GitHub Registry → 校验并安装不可变插件包 → 隔离 WASM Runtime
                                                   ↓
                       受控 Host HTTP / Credential / KV / Log / Event
                                                   ↓
                OnlineLibrary / Metadata / Notification / DownloadPlan / ...
```

下载入库的固定数据流为：

```text
Plugin DownloadPlan / ProviderMetadata
        ↓
Server DownloadService / MediaTool
        ↓
Server TransferService
        ↓
Local executor / cloud UploadDriver
        ↓
Server NFO/JPG + library reconciliation
```

约束：

- capability 可组合，不能用互斥 `type` 把插件锁死在单一领域。
- PT 站点发现与下载保持 Server 内建，不允许第三方插件注册 PT adapter。
- 默认运行时是无 WASI 的低权限 WASM；HTTP、凭据、事件和调度由宿主代执行并逐项授权。
- 将来确需原生 SDK 的高权限能力使用独立进程，不回退到进程内 Go plugin。
- 插件不能注册裸 Gin 路由、读写全局数据库、读取全部凭据、执行任意命令或注入管理端/Player JavaScript。
- 插件不能获得本地绝对路径、Storage 凭据或通用上传/移动/删除 API。目标媒体库、Profile、命名、转移方式和冲突策略都由 Server 快照并执行；新云盘只需实现宿主 `UploadDriver`，既有插件便可自动复用。
- 插件 UI 只返回版本化 `configSchema` 和 `settingsPage` 声明式 DTO，由宿主白名单组件渲染；未知组件、Schema 外字段和越界选项必须拒绝。
- `media.metadata` 只能服务于同一插件连接产生的内容。Server 保存带插件 ID、版本、连接和内容身份的不可变快照，停用/卸载后已入队任务仍可入库；该 Provider 不进入本地、115、qBittorrent 或其他插件的全局刮削链。
- 在线导航分成标准物理媒体库分类和插件声明式树两类：普通媒体库从其 Profile 顺序发布一级分类；插件只有在 Manifest 声明 `navigationMode=hierarchical` 时才能返回 `branch/feed` 树。Server 对分支签发绑定连接、深度与祖先链的短时 HMAC token，限制 8 层与每层 100 项并拒绝循环，Player 不接触插件 node key、提供方路径或私有路由。
- 在线播放插件返回的业务错误只按受控 code 映射为 Server 自有错误与文案；插件 message、CDN URL 和 token 不进入 API。DASH 视频与音频分别注册，轨道优先选择 AVC/AAC，并从 `baseUrl/backupUrl` 中选择可达候选。
- 在线资产 Host 默认只允许标准 HTTPS；为 Bilibili 等已知 CDN 播放资产额外允许 `4483/8082`，且该例外只作用于短时资产注册/读取/重定向，不作用于普通插件 HTTP。域名 Manifest 权限、公网 DNS/IP 复验、重定向限制与跨域凭据清除仍逐跳执行。
- 固定内容 WASM 仅作为自动化 ABI fixture，不发布给用户；正式能力由独立安装的真实插件验证。

Bilibili 的站点 API、登录态、分页、签名、播放与下载解析全部位于插件包。Server 核心只处理标准 operation、权限、DTO、任务和安全网关，删除或停用 Bilibili 插件不能影响本地、115、Emby/Jellyfin、PT 等核心功能。

## 18.1 媒体库结构诊断、修复与元数据编辑

MediaLibrary 的扫描器仍以只读索引为默认边界；目录写入必须经过独立的结构修复服务。首次来源版本或真正替换后的来源版本在完整扫描与识别收敛后自动诊断恰好一次，后续只在管理员手动点击时重新诊断。Server 使用与 Transfer 相同的 Profile、固定 `电影` / `电视剧` 根和命名模板生成诊断计划，只记录 `healthy/issues/failed` 状态并提示管理员，不自动移动已有内容。管理员可按问题类型或跨分页选择显式提交修复；如果旧作品未主动修复，新内容入库前必须先同步修复同 TMDB 作品，失败时阻止形成第二套目录。

结构修复由 provider-neutral `StructurePlanner` 与严格 `MediaLibraryStructureBackend` registry 组成。本地和 115 backend 只负责在各自存储语义中执行同一不可变计划：视频、字幕、NFO 和图片作为关联资产一起移动；旧目录只有在仍位于媒体库根内且已经为空时才能删除。目标冲突作为一个问题保存全部来源成员，可选择唯一推荐来源、指定来源、全部保留为 `(2)/(3)…` 版本或本次跳过；没有唯一推荐时批量推荐自动跳过。选择只写草稿，预览与执行分离，确认令牌绑定用户、媒体库、诊断、来源版本、generation、规则和计划且短时单次有效。完成后只唤醒现有 LibrarySupervisor 重新扫描，不创建第二套 watcher。计划、provider identity、原始 work key 与 checkpoint 是服务内部状态，不进入浏览器 DTO。

诊断摘要可继续保持有界，但操作真相是数据库中当前诊断的全部问题与全部冲突成员；`GET .../structure/issues` 提供 50/100/200 的 Server 分页、筛选与真实总数，不能从最多 100 条摘要样本反向恢复标题或选择范围。已正确识别作品的路径差异按当前 Profile 模板拆成 `naming_mismatch`（只修改标题/年份/季集/版本控制的命名段及文件名）与 `location_mismatch`（层级或分类路由位置变化）；旧 `path_mismatch` 只读兼容到下一次重检。按分类跳过由服务端工作区覆盖当前诊断的全部分页结果，只记录本次意图，不移动文件或永久忽略。所有浏览器字段只使用安全相对摘要和库作用域 opaque token。冲突落选文件必须先进入可恢复回收区再移动保留项：本地移动到媒体库内 `.ohmycine-recycle/<draft>/...` 且扫描器永久忽略该目录；115 只调用 provider 原生 `Recycle`，并继续由连接上已有的定时回收站清空策略独立处理。没有可恢复能力时拒绝，任何路径都不得永久删除。执行前逐项复核根边界、稳定身份、名称、类型和大小；全部保留版本必须避开健康文件与既有 `(2)` 等目标。显式 `SxxEyy` 可与中文标题或发布文本直接相邻，同时仍拒绝嵌入 ASCII 单词内部的伪标记。

同一有效 `recognition_id` 的未识别分集在当前诊断中合并成一个作品级问题，主列表只携带最多 8 个安全来源预览，完整来源通过问题 token 分页读取。每个当前诊断可为每个用户建立独立的 Server 持久处理工作区；`pending/handled` 由服务端跨完整分页计算，保存、修改、撤销和批量冲突选择都使用 review revision CAS。主动重新检测建立新 diagnosis job 后清理旧工作区，但已写入 catalog 的人工识别事实继续保留。工作区 revision 绑定冻结预览，任一选择变化都会令旧预览失效；修复任务一旦入队，对应选择标记为 submitted，不能从工作区反向撤销已提交的移动或回收操作。人工识别刷新投影时会删除被替换 issue token 上尚未提交的破坏性选择，恢复自动识别不会保留“已人工识别”投影。

媒体清单的完整元数据编辑以一个作品的全部 recognition 为事务边界。可编辑字段包含标题、日期、简介、标语、状态、评分、时长、季集统计、类型/国家/语言/工作室、导演/编剧/演员和受验证的 TMDB 图片；TMDB ID、媒体类型及外部身份不接受浏览器修改。保存时先乐观校验全部 recognition revision，再在同一事务中更新 recognition 与 entry，只推进一次 artifact generation 和 media change；任一季或记录发生并发变化时整次回滚。手动识别、重新刮削和清除人工匹配继续复用既有识别器边界。

下载新建页支持一行一个 URL、磁力或 115 分享的批量请求，最多 50 条，去空行并保序去重。batch handler 对每条输入复用单条 `Submit` 的权限、路由预览、下载器兼容、凭据加密、审计与队列逻辑，并按原输入索引返回逐条成功/失败；响应不回显原始链接。页面轮询只更新任务事实，只有下载器或来源类型实际变化时才重取路线，不能覆盖用户正在编辑的下载器、目标库、来源或文本。

### 目录诊断复核与升级兼容

同一媒体库有未结束的文件操作时，队列可领取该库已登记的只读诊断任务。诊断读取已发布目录，提交结果前复核目录、规则和来源版本。文件整理仍需通过原有写入检查，预览与确认继续复核计划和文件事实。

本地扫描与云端扫描成功时都记录完整发布事实，避免初次自动诊断漏触发。已保存的诊断代次与实际执行计划代次分开：普通扫描后仍可对剩余问题重新预览、人工识别和分类型提交；已经发出的旧预览与任务继续严格校验当前来源、代次、规则和文件事实。诊断提交事务内再次核对这些边界，不能让过期后台结果覆盖新目录。

问题摘要、分类计数和分页列表统一由完整问题表投影；冲突按组计数，人工识别与修复后在同一事务更新。目录记录重复不等于真实文件重复，识别冲突也不直接回收：这两类只允许核对/跳过。预览及执行均验证来源路径和 Provider 身份，覆盖旧排队计划、无需移动的保留文件及伴随文件，防止同一实体同时进入保留和回收。

v72 仅对旧版“有问题摘要、无完整明细”的库标记一次兼容重建；从现有 catalog 恢复问题列表，不扫描网盘、不移动文件、不清空人工识别。已健康库和有效完整问题保持不变。启动恢复遇到正常扫描代次变化时推迟重试，不阻止 Server 启动。

## 19. 配置文件格式

```yaml
# configs/config.example.yaml

server:
  host: 127.0.0.1               # 默认仅本机；部署时显式修改
  port: 3000
  mode: release                 # debug/release
  public_origin: "https://server.example.test"

database:
  driver: sqlite
  dsn: ./data/ohmycine.db
  # driver: postgres
  # dsn: "host=localhost user=omc password=xxx dbname=ohmycine port=5432"

proxy:
  # 302 URL缓存过期时间
  cache_ttl: 30m
  # 是否允许CORS
  cors: true

# 元数据
metadata:
  tmdb_api_key: ""
  language: "zh-CN"             # TMDB返回语言
  image_quality: "original"     # 海报质量: original/w500/w300

# 日志
log:
  level: info                   # debug/info/warn/error
  file: ./logs/ohmycine.log
  max_size: 100                 # MB
  max_backups: 3

# 不提供默认管理员密码。首次访问 /setup 通过事务创建唯一 owner。
```

## 20. Docker 部署

```yaml
# docker/docker-compose.yaml

services:
  ohmycine-server:
    image: ohmycine/server:latest
    container_name: ohmycine-server
    restart: unless-stopped
    ports:
      - "3000:3000"
    volumes:
      - ./data:/app/data                    # 数据库
      - ./configs:/app/configs              # 配置
      - ./strm:/app/strm                    # STRM输出目录
      - ./downloads:/app/downloads          # 下载临时目录
      - ./logs:/app/logs                    # 日志
    environment:
      - TZ=Asia/Shanghai

  # 可选: Emby
  emby:
    image: emby/embyserver:latest
    container_name: ohmycine-emby
    restart: unless-stopped
    ports:
      - "8096:8096"
    volumes:
      - ./emby/config:/config
      - ./strm:/media/library               # 共享STRM库
    environment:
      - TZ=Asia/Shanghai

# 可选: qBittorrent
  qbittorrent:
    image: linuxserver/qbittorrent:latest
    container_name: ohmycine-qbittorrent
    restart: unless-stopped
    ports:
      - "8080:8080"
      - "6881:6881"
    volumes:
      - ./qbittorrent/config:/config
      - ./downloads:/downloads
```

### 目录转换前的连接来源保护


修改连接凭据/地址不能仅凭 Connection ID 相同就沿用旧媒体库。Server 比较规范化后的实际凭据；同值重存、改名与回收站配置不重建目录，启停连接只更新配置围栏。真正更换来源时，已采用分代目录的库会与连接保存一起切到空的新来源目录并发布移除通知，保留旧身份记录；尚未转换的旧库会返回 409，提示先新建连接再逐库修改来源，避免旧账号文件被错误解释为新账号文件。一次连接修改最多关联四个媒体库（包含旧格式库）；更多时需逐库迁移，转换中的库需先完成或恢复转换。

旧扫描暂存的清理由已有后台维护循环接管：每轮最多检查 250 个扫描任务、删除 250 条超过七天的终态暂存，并在写入时重新验证状态。启动不再全量删除旧暂存；运行中与近期任务的恢复数据不受影响。此处清理不涉及媒体文件或用户回收站。

## 21. 公网传输节点

`ohmycine-node` 与 Server 同仓发布，但运行时是独立二进制、进程、配置、
SQLite、日志和安全身份。Node 不是第二个 Server：媒体识别、分类、命名、冲突
选择和最终路径都由主 Server 冻结，Node 只连接管理员已有的 qBittorrent 或按
任务授权访问 115，并执行冻结操作。

首版路线为 qB/PT→115、qB/PT→主 Server 本地库、115 A→115 B、115→主
Server 本地库。一个下载任务只能绑定一个最终媒体库。远端 qB 做种源不能移动；
网盘目标由 Node 直接上传，本地目标由 Server 主动通过 8 MiB Range 分块拉取，
校验 SHA-256 后才进入现有本地 Transfer。

下载器仍在 Server 的“下载器管理”中添加，运行位置可选主 Server 或 Node。
存在任何下载任务后，Node、qB 路径映射、115 来源 Storage 和来源目录都不能
修改，避免历史任务恢复时漂移；名称、启停和可续签凭据仍可维护。新 Provider
进入正式下载/存储能力时，必须同时实现 Node 适配，或明确显示不支持 Node。

远端下载器确认完成后，Server 先保存 `completed_unverified`，再读取实际文件清单、校验并进入共享识别和 Transfer。文件核对失败保留原 provider 身份、冻结选集和追更占用，重试从原清单核对继续，页面显示“继续核对并入库”。文件导出准备属于正常等待，不消耗普通失败预算。

Node 的 `downloader_category_export_v1` 能力支持下载任务内部的分类目录导出。原任务根保持固定，Manifest 仅凭同一 Server、下载器、任务、provider 身份以及成功 `set_category` 收据，定位到原任务根的一个分类子目录。导出复用原 operation key，恢复期间只读核对，不重新移动文件。没有该能力的旧 Node 仍可复用已有的完整导出，新的分类目录导出返回明确的节点升级提示。最终导出继续校验路径、普通文件、大小和 SHA-256，并遵守原选集范围。

Node 安装只安装 `ohmycine-node`，不安装 qBittorrent、防火墙或反向代理。正式
Server 可生成 Linux bash 或 Windows PowerShell 完整命令；命令先校验 RSA-3072
签名清单和 installer SHA-256，再执行对应平台安装器。开发构建不生成伪官方命令。

### 诊断工作区的当前用户摘要

`GET /api/v1/media-libraries/{id}/structure/issues` 在同一只读快照中返回分页列表及工作区摘要。`total` 受分类和 `review_state` 筛选；`pending_total`、`handled_total`、`pending_repairable_count`、`pending_classifications`、`handled_classifications` 始终覆盖当前用户、当前诊断的全部可处理问题，不受页码或分类筛选影响。缺集提示不计入工作区摘要。`diagnosis_revision` 与诊断详情的 `revision` 一致，`review_revision` 是当前用户工作区版本。

摘要沿用列表的诊断任务、诊断代数和来源版本边界，不使用随后普通扫描的代数去替换诊断快照。跳过只保存在该用户本次诊断中，重载仍能从已处理列表撤销；原始诊断发现数不代表尚待用户处理的数量。读取失败返回错误，客户端必须显示不可用，不能替换成健康的零计数。概览仅为当前选中库读取小页摘要，不为每张媒体库卡产生额外查询。

## PanSou 网盘与磁力站点

原生 `pansou_tg` 保留 `cloud_share` 站点身份，默认聚合 TG 和实例已启用插件。频道支持仅自定义或默认追加；当前用户可用网盘决定自动类型集合，始终包含磁力。每条结果分别保存真实的分享或 BT 来源，推荐、预览、订阅和最终提交共同使用该事实；夸克只提供分享转存，不提供云离线。搜索使用有界结果快照翻页，旧客户端通过能力协商继续接收可识别类型。配置与接口详见 [PanSou 网盘与磁力](../deployment/tg-cloud-sites.md)。

## 来源感知下载路由

订阅通过可选 `filters.acquisition_preference` 冻结资源获取顺序：新默认 `transfer_first` 先选择符合实际缺集及质量/字幕约束且路线可执行的分享，再选择其他渠道；旧快照省略该字段时保持原顺序。来源 tier 在有界准备及 greedy 覆盖比较之前生效，接受后按剩余实际文件重新收窄，不改变未知写入的占用和停止回退规则。独立全局默认使用既有权限及 revision CAS，仅影响新表单。

提供方只通过中立可选错误合同报告真实本地冷却截止，115 从受保护的 backoff/circuit 状态读取；业务层不解析文案或周期猜时间。FollowRun 持久化安全期限和原因，当前列表按 owner/订阅/revision/lifecycle/LastRunID 批量投影，历史保留自己的事实。网页当前倒计时共用一个时钟，运行历史显示记录时间及截止事实；列表读取不访问提供方，到时不自动重发。普通 PanSou `received` 是正常状态，只有实际失败/截断等进入警告。字段、迁移及兼容细节见 [Follow 等待与来源偏好](../api/follow-wait-and-preference.md)。

下载器通过 `sort_order,id` 形成管理员可调整的全局顺序。站点搜索结果的来源由 Server 保存的站点和用户绑定结果令牌决定：PT 固定首个可用 qBittorrent，115 分享固定首个可转存的 115 下载器；公开 BT 在所选目标库上按顺序检查兼容下载器，只有明确未创建任务的提交拒绝才尝试下一个。任务建立后不换下载器。手动入库优先选媒体库列表中排序最靠前且可路由的库，切换目标库会重新计算。订阅从下一次运行起按每条结果选路，旧版固定下载器快照会读取为来源优先策略，已有任务的路线保持冻结。

Server 管理网页调用 `POST /api/v1/sites/routes/recommend` 和 `POST /api/v1/follows/routes/preview`；Player 使用 `POST /api/v1/player/discovery/routes/recommend` 和 `POST /api/v1/player/discovery/follows/routes/preview`。推荐只返回当前用户可见的安全路线信息，不返回站点凭据或下载来源；最终提交再次校验。管理员可通过 `PUT /api/v1/downloaders/order` 提交完整下载器顺序。新的订阅写入使用版本 2 的 `routing_policy=source_priority`，旧版固定 `downloader_id` 写入收到明确的升级错误。

可配置的 Torznab 和 PanSou 服务地址支持 HTTP/HTTPS、Docker 服务名、IP 与自定义端口；HTTPS 仍校验证书。其他适配器继续执行各自已有的来源合同。连接测试对根地址先探测 `/api`，仅在 404 时回退到 Jackett 的 Torznab 汇总路径。搜索时，根地址及显式 Jackett 全部索引器地址优先访问与 Jackett 网页相同的 `/api/v2.0/indexers/all/results` 手动搜索接口，按上游顺序分成每页 100 条；该接口不存在（404/405）才走原 Torznab XML 接口。其他显式 Torznab/Prowlarr API 路径维持原状。Jackett 网页自身可能返回不相关标题，因此此模式保留原始结果；通用 Torznab XML 仍按标题过滤。下载地址继续限制为同协议、同主机，来源中的 API Key 不保留在结果身份内，取种时使用已加密配置中的 Key。HTTP 的 API Key 会明文传输，站点表单向管理员提示这一点。

## 插件原生本地离线合同

Server 0.1.1 新增 Runtime op20 和 Player offline-plan/offline-assets 路由，控制清单有界展开，媒体由 Player 下载到本地，不创建 Server 入库任务。详细请求、响应、授权及限制见 [插件原生离线下载](28-plugin-native-offline.md)。


## 慢速站点与同站渐进结果

搜索请求、限速等待、站点聚合及整轮搜索采用独立预算；历史连接超时保留，Torznab缺省搜索请求为120秒。网页与Player入库通过可选progress_version=2接收同一站点已校验的累计快照和真实阶段，晚期失败保留已发结果。未协商客户端、JSON及Follow每站只消费最终组；Follow搜索未完成不能保存正常no_match。配置迁移、SSE兼容字段、claim生命周期和字节上限见[慢速站点搜索与渐进结果](30-progressive-site-search.md)。

## 入库任务与已有媒体导航

Player 的入库查询、分页列表在同一只读事务中核对任务所有者、资源权限和有效媒体目录。可选 `catalog_target: {library_id, work_token}` 只指向当前用户可读、启用的目标库中的真实作品，既有剧集可以在下一集排队、下载或失败时继续打开；该字段不代表本次任务已完成，也不替代普通目录和播放授权。

本次完成需要同一个下载、转存及其队列所有者，已结算的物理操作凭证、完整成功文件数、所有视频的有效目录成员，以及成功 `transfer_batch` 的原始发布凭证。发布事务在私密 checkpoint 写入带版本和显式零值的 `acquisition_publication_scope`，绑定库、source epoch、来源根生命周期与来源指纹。根切走再切回、来源连接代际变化、缺成员及旧凭证均不能按同名作品推断成功。普通作品排除或恢复不改变来源根生命周期。

物理操作完成但目录尚未发布时返回 `import/publishing`；旧任务已有发布时间却缺少完整原证据时，兼容该状态并返回固定安全码 `acquisition_publication_unverified`，界面显示“入库结果待核对”。不会伪造发布、重放云操作或重新扫描，已有授权作品仍可独立导航。媒体库分类只包含真实分类，入库过程留在任务和条目状态中。


## 实际资源清单与选择获取合同

资源搜索先由Server统一检查115／夸克分享、原始种子或磁力元数据，再把实际文件交给共享媒体识别与选择器。公开接口是成对的 Session／Player `POST /discovery/content-preview` 和 `POST /discovery/content-selection`，完整路径与请求／响应见 [资源内容与洗版OpenAPI](../api/resource-content.openapi.json)。Provider内部ID、原始索引、tracker和凭据不作为浏览器权限；浏览器只持有短期不透明凭证。

只读检查与最终获取分离。BT元数据解析不依赖下载器或Node在线；授权关联允许读取分享时，不因缺少接收目录拒绝纯读取。自动PanSou来源筛选和最终转存仍检查可用接收器、目标库、账号范围与能力。获取时冻结实际子集及摘要，原始种子info字节保持不变，只把计划交给选定执行器；不把files选择模式降级为整包获取。

单电影／单集洗版是同一获取链的替换意图。持久记录捕获的旧版本、确切新导入与目录／产物完成证据，先保留两个版本，再通过Storage声明的回收能力处理本次旧文件及独占字幕。未知写结果只核对原操作，重启或授权刷新不改变任务身份；无法回收时提前说明，不永久删除代替回收。

选集与普通下载的原生归属双向隔离。普通入口不能通过同hash重复提交、按标签查询或取消操作采用受管选集；创建前的“不存在”证据必须是完整有效的原生响应，缺字段和`null`不是空列表。115在同一加密操作账本中为普通已知BT写入建立临时资源占用，明确确认后用CAS释放，未知结果继续核对原操作；其本机单计划wanted的独占声明仍保留，不能据此宣称支持可变选集合并或远端wanted。旧Node的普通115操作在Server发放授权前受同一资源占用约束，不把未持有该账本的Node当作归属权威。


精确选集由可选执行接口承担：普通任务客户端负责持久任务身份，`SelectiveFilesClient`负责单计划输出与控制，`SelectionGroupClient`负责受管同资源引用的原生选择合并。是否支持文件选择、共享选择、云分享接收、远程执行和回收分别声明，不能因实现一个接口就默认其它能力也可用。qB原始种子保持不变，停止提交后映射原生索引、设置并读回优先级，再开始下载；每个引用只交付自己的文件。受管源清理由既有做种／整理流程核对消费者和代际后执行，不递归删除未知文件。

115当前精确BT路线是v1单计划wanted，使用独立的加密提供方操作收据和账号级资源占用。它支持本次冻结子集，尚不声明同hash增量union或Node远程wanted；旧记录、已知不完整提交及跨Connection账号冲突必须按原收据恢复。115／夸克分享转存继续走真实文件叶子的独立能力。旧Quark收据、密文purpose与观察屏障不迁移到新表。

Node通过`selective_files_v1`及`selective_files_union_v1`协商，旧Node在提交前排除。私有种子来源加密，临时密钥只经封装授权传送；刷新授权不改变原操作身份。Node的总并发限制实际提供方／上传／校验／导出工作，保留取消控制通路；它不代表外部qB进程的带宽限制。

新订阅默认优先简体中文、其次繁体中文；未确认字幕仍允许下载并提示。全局默认和逐订阅均可改为忽略／优先／必须，语言顺序保存在各自快照；没有字幕字段的旧订阅保留原忽略行为。默认值编辑采用revision比较更新，不回写已存在的订阅。

## 统一离线生命周期与下载器准入

云端离线采用 source-aware capability、原始持久 dispatch/accepted clock、30 分钟绝对期限、精确 required-goal 完成和 keep-output 控制。下载器 admission 与 Job lease 分开，独立对象并发默认 2；正常进度/metadata/重连使用有界观察，旧历史占用通过原任务只读核对收敛。失败历史与显示行分离，手动单次确认与 Follow 路线跳过共享同一 Submit 守卫。Node 使用 cloud_offline_lifecycle_v1，旧 accepted plan0 保持原授权自然结算；详细合同见 [云端离线获取](../api/offline-acquisition.md)。
