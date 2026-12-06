"""中文基准语料与查询 v1（文档 19.5 起步版；随代码维护，版本 BENCHMARK_VERSION）。

覆盖（19.5）：中文混合实体、英文术语、数字、否定词、专有名词、长文档片段；
架构特有样例两类：反证召回（含「不/未/失败」否定语义证据）与冲突召回
（同主体同谓词、不同限定条件、时间条件重叠）。

- 冲突对：同 subject_key + predicate + 重叠 valid_range，正文不同 → 冲突扩展必达；
- 反证对：否定语义文档（不/未/失败）与正向声明同主题 → 反证召回必达；
- expected_filtered：Tombstone 样例，包内不得出现（过滤后真实召回率分母剔除）；
- 查询为紧缩名词短语（避免高频虚词稀释 ts_rank_cd 排序，10.3 路径特性）。
"""

from __future__ import annotations

from agent_memory.retrieval.benchmark import (
    CATEGORY_CONFLICT,
    CATEGORY_COUNTEREVIDENCE,
    CATEGORY_ENGLISH_TERM,
    CATEGORY_LONG_FRAGMENT,
    CATEGORY_MIXED_ENTITY,
    CATEGORY_NEGATION,
    CATEGORY_NUMBER,
    CATEGORY_PROPER_NOUN,
    BenchmarkDoc,
    BenchmarkQuery,
)

#: 冲突对：(编号, 主体, 谓词, 版本A 文本, 版本B 文本)——B 为不同限定条件
_CONFLICT_PAIRS: list[tuple[str, str, str, str, str]] = [
    (
        "玄鸟电池",
        "续航",
        "玄鸟电池在常温工况下续航可达五百二十公里。",
        "玄鸟电池在低温零下二十度工况下续航只有三百八十公里。",
    ),
    (
        "青梧云平台",
        "并发能力",
        "青梧云平台标准配置下支持十二万并发连接。",
        "青梧云平台开启全量审计日志后只能支持八万并发连接。",
    ),
    (
        "白泽风控引擎",
        "误报率",
        "白泽风控引擎在常规流量下误报率为百分之零点八。",
        "白泽风控引擎在促销尖峰流量下误报率上升到百分之三点五。",
    ),
    (
        "朱雀推荐系统",
        "点击率",
        "朱雀推荐系统冷启动阶段点击率为百分之二点一。",
        "朱雀推荐系统全量数据训练后点击率达到百分之四点六。",
    ),
    (
        "麒麟支付网关",
        "支付延迟",
        "麒麟支付网关同城双活部署下支付延迟四十五毫秒。",
        "麒麟支付网关跨地域容灾模式下支付延迟两百六十毫秒。",
    ),
    (
        "鸿蒙车机系统",
        "启动时间",
        "鸿蒙车机系统冷启动时间八秒。",
        "鸿蒙车机系统开启全量导航预载后冷启动时间十四秒。",
    ),
    (
        "玄武存储集群",
        "可用性",
        "玄武存储集群三副本配置下可用性百分之九十九点九五。",
        "玄武存储集群降级两副本运行时可用性百分之九十九点五。",
    ),
    (
        "苍梧大模型",
        "评测准确率",
        "苍梧大模型在通用知识评测上准确率百分之七十八。",
        "苍梧大模型在医疗垂直评测上准确率百分之六十一。",
    ),
    (
        "灵犀语音识别",
        "字错率",
        "灵犀语音识别安静环境字错率百分之三点二。",
        "灵犀语音识别车载噪声环境字错率百分之十一点七。",
    ),
    (
        "句芒编译器",
        "编译耗时",
        "句芒编译器增量编译耗时六秒。",
        "句芒编译器全量编译耗时两百四十秒。",
    ),
    (
        "夔牛消息队列",
        "吞吐量",
        "夔牛消息队列单集群吞吐九十万条每秒。",
        "夔牛消息队列开启镜像同步后吞吐五十五万条每秒。",
    ),
    (
        "夫诸监控平台",
        "采集间隔",
        "夫诸监控平台默认指标采集间隔十五秒。",
        "夫诸监控平台高精度模式采集间隔一秒。",
    ),
]

#: 反证对：(编号, 主体, 主题词, 正向文本, 否定文本（含 不/未/失败）)
_COUNTER_PAIRS: list[tuple[str, str, str, str, str]] = [
    (
        "青梧云平台",
        "压力测试",
        "青梧云平台已通过十万并发压力测试，全部指标达标。",
        "复测记录：青梧云平台未通过压力测试，峰值并发下请求失败率超过阈值。",
    ),
    (
        "玄鸟电池",
        "循环寿命",
        "玄鸟电池循环寿命测试通过，一千次循环后容量保持百分之九十二。",
        "审计发现：玄鸟电池循环寿命测试未通过，五百次循环后容量快速衰减，判定失败。",
    ),
    (
        "白泽风控引擎",
        "规则覆盖",
        "白泽风控引擎规则覆盖评估通过，覆盖全部已知欺诈模式。",
        "回归报告：白泽风控引擎规则覆盖评估未通过，跨境洗钱模式不在覆盖范围。",
    ),
    (
        "朱雀推荐系统",
        "实验结论",
        "朱雀推荐系统新策略实验结论为正向，关键指标全部提升。",
        "复查结论：朱雀推荐系统新策略实验不成立，留存指标未提升，假设失败。",
    ),
    (
        "麒麟支付网关",
        "容灾演练",
        "麒麟支付网关容灾演练成功，切换时间满足目标。",
        "演练纪要：麒麟支付网关容灾演练失败，切换超时且数据不一致。",
    ),
    (
        "鸿蒙车机系统",
        "兼容性验收",
        "鸿蒙车机系统兼容性验收通过，全部机型适配完成。",
        "验收记录：鸿蒙车机系统兼容性验收未通过，两款旧机型无法启动地图服务。",
    ),
    (
        "玄武存储集群",
        "数据校验",
        "玄武存储集群数据校验通过，全量数据一致。",
        "校验报告：玄武存储集群数据校验未通过，发现不一致分片，修复失败。",
    ),
    (
        "苍梧大模型",
        "幻觉检测",
        "苍梧大模型幻觉检测评测通过，误答率低于基线。",
        "评测补充：苍梧大模型幻觉检测未通过，长尾事实误答率不降反升。",
    ),
    (
        "灵犀语音识别",
        "唤醒测试",
        "灵犀语音识别唤醒测试通过，远场唤醒率达标。",
        "测试记录：灵犀语音识别唤醒测试未通过，五米外唤醒失败率过高。",
    ),
    (
        "句芒编译器",
        "回归测试",
        "句芒编译器回归测试通过，全部用例绿色。",
        "回归日报：句芒编译器回归测试未通过，向量化模块用例失败。",
    ),
    (
        "夔牛消息队列",
        "丢包测试",
        "夔牛消息队列丢包测试通过，高负载下零丢失。",
        "压力记录：夔牛消息队列丢包测试未通过，持续高负载下出现丢失。",
    ),
    (
        "夫诸监控平台",
        "告警准确率",
        "夫诸监控平台告警准确率验收通过，误报低于千分之五。",
        "验收复盘：夫诸监控平台告警准确率验收未通过，夜间误报未收敛。",
    ),
]

#: 中文混合实体（公司/人名/产品/数字混排）
_MIXED_ENTITY_DOCS: list[tuple[str, str]] = [
    (
        "澜舟科技架构调整",
        "杭州澜舟科技首席架构师林书言在二零二六年三月宣布重构检索中台，团队扩至四十人。",
    ),
    ("沧海数据融资", "沧海数据完成 C 轮融资，投资方为云岫资本，估值达到六十亿元人民币。"),
    ("林书言技术分享", "林书言在 QCon 北京站分享了澜舟科技的混合检索实践，听众超过八百人。"),
    ("南岭智驾路测", "南岭智驾的路测车队累计里程突破两百万公里，覆盖深圳与杭州两地。"),
    ("沈砚秋任职", "沈砚秋出任南岭智驾算法负责人，此前在鹏城实验室工作七年。"),
    ("云岫资本报告", "云岫资本年度报告指出，二零二五年企业智能体市场规模达到一百二十亿元。"),
    ("鹏城实验室合作", "鹏城实验室与沧海数据共建联合实验室，研究方向为长时记忆与检索增强。"),
    ("澜舟科技发布会", "澜舟科技发布青梧云平台三点二版本，新增跨语言召回能力。"),
    ("沈砚秋论文", "沈砚秋与林书言合著的论文被 ACL 二零二六接收，主题为中文否定语义检索。"),
    ("南岭智驾供应链", "南岭智驾与玄鸟电池签署五年供货协议，合同金额三十亿元。"),
    ("沧海数据人事", "沧海数据任命顾长风为首席安全官，负责数据合规与加密体系。"),
    ("顾长风访谈", "顾长风在接受访谈时表示，密钥销毁证明是客户信任的关键环节。"),
    ("云岫资本投资", "云岫资本领投夔牛消息队列的 A 轮融资，金额为两亿元。"),
    ("鹏城实验室开放日", "鹏城实验室开放日展示句芒编译器，演示增量编译六秒完成。"),
    ("澜舟科技专利", "澜舟科技获得检索融合相关发明专利授权，发明人为林书言与沈砚秋。"),
]

#: 英文术语嵌入中文
_ENGLISH_TERM_DOCS: list[tuple[str, str]] = [
    ("pgvector 索引选型", "向量检索使用 pgvector 的 HNSW 索引，召回率优于 IVFFlat，但构建更慢。"),
    ("ts_rank_cd 说明", "词法排序使用 ts_rank_cd，与 BM25 不同，不包含 IDF 权重。"),
    ("HNSW 参数调优", "HNSW 的 ef_search 越大召回越高，延迟也越高，需要按 SLA 权衡。"),
    ("RRF 融合公式", "RRF 融合按 rank 倒数加权，常数 k 取六十是常见起点。"),
    ("ONNX 模型部署", "Embedding 使用 ONNX Runtime 部署本地模型，三平台均可运行。"),
    ("UUIDv7 标识", "所有对象标识使用 UUIDv7，按时间有序，利于索引局部性。"),
    ("GIN 索引维护", "search_documents 的 GIN 索引需要定期 VACUUM，否则查询变慢。"),
    ("SQL 事务边界", "模型调用必须在数据库事务之外，使用 INV-016 护栏拦截违规。"),
    ("JSONB 结构化", "上下文包以 JSONB 存储正文，删除传播依赖 package_item_refs 结构化引用。"),
    ("TSTZRANGE 时间", "有效时间使用 TSTZRANGE 左闭右开区间，禁止空区间。"),
    ("Brier 校准", "概率判断使用 Brier score 校准，按主题与期限分组评估。"),
    ("Alembic 迁移", "数据库结构变更使用 Alembic 迁移，迁移前必须跑 EXPLAIN ANALYZE。"),
    ("PITR 备份", "备份采用 PITR 策略，恢复演练需要每月执行一次。"),
    ("SHA256 内容寻址", "Artifact 使用 SHA256 内容寻址，同 Scope 内哈希唯一。"),
    ("REST API 约定", "查询接口遵循 REST API 约定，错误返回 application/problem+json。"),
]

#: 数字密集事实
_NUMBER_DOCS: list[tuple[str, str]] = [
    ("版本号发布", "检索服务三点二点一版本于二零二六年十一月发布，修复十七个缺陷。"),
    ("容量规划", "集群规划容量为一千零二十四块硬盘，单盘十六 TB，总容量十六 PB。"),
    ("性能基线", "性能基线要求 P99 延迟低于一百五十毫秒，吞吐不低于每秒三千次查询。"),
    ("错误率统计", "二零二六年第三季度平均错误率为百分之零点一二，低于百分之零点五的目标。"),
    ("存储成本", "每月存储成本为四十八万元，其中备份占比百分之三十。"),
    ("用户规模", "平台注册用户达到两千三百万，月活用户为八百六十万。"),
    ("数据规模", "累计沉淀证据片段一亿两千万条，声明版本四千七百万个。"),
    ("网络带宽", "跨机房同步带宽为四十 Gbps，高峰期占用率百分之七十五。"),
    ("温度范围", "设备工作温度范围为零下二十摄氏度到五十五摄氏度。"),
    ("价格调整", "标准版定价调整为每年十二万八千元，企业版为每年四十五万元。"),
    ("里程统计", "测试车队累计里程两百三十七万公里，其中高速占比百分之四十二。"),
    ("电力消耗", "数据中心月均电力消耗为三百二十万度，PUE 降到一点二五。"),
    ("招聘计划", "二零二七年计划招聘一百二十名工程师，其中算法岗四十名。"),
    ("赔付金额", "保险赔付金额为八百六十万元，涉及三百二十个订单。"),
    ("会议规模", "开发者大会报名人数一万两千人，设三个分会场。"),
]

#: 否定词覆盖（独立样例）
_NEGATION_DOCS: list[tuple[str, str]] = [
    ("不支持降级", "明确说明：旧版本协议不支持自动降级，升级失败时无法回滚。"),
    ("未授权访问", "安全公告：未授权访问已被拦截，不存在数据泄露。"),
    ("无法复现", "缺陷复查显示该崩溃无法复现，不再跟进。"),
    ("不承诺兼容", "文档注明：测试版接口不承诺向后兼容，请勿用于生产。"),
    ("零丢失不成立", "压测证明高负载零丢失不成立，必须开启确认机制。"),
    ("无隐藏费用", "合同条款无隐藏费用，超额部分按量计费。"),
    ("非实时同步", "该通道为非实时同步，延迟最长五分钟。"),
    ("拒绝执行", "操作被策略拒绝执行，需要管理员二次审批。"),
    ("不含敏感信息", "导出报告不含敏感信息，已通过脱敏检查。"),
    ("不参与排名", "缓存命中次数不参与检索排名，仅用于性能分析。"),
]

#: 专有名词（地名/人名/产品名）
_PROPER_NOUN_DOCS: list[tuple[str, str]] = [
    ("敦煌数字化", "敦煌研究院完成莫高窟第三百二十窟数字化，精度达到毫米级。"),
    ("景德镇陶瓷", "景德镇陶瓷博物馆引入溯源系统，每件瓷器都有唯一数字身份。"),
    ("钱塘江潮", "钱塘江观潮节十月举行，安全管理方案由之江大学团队参与制定。"),
    ("武夷山茶", "武夷山大红袍核心产区启用卫星遥感监测，防止违规扩种。"),
    ("张衡地动仪", "科技馆复原张衡地动仪模型，参观者可触发内部机关演示。"),
    ("郑和航海图", "档案馆展出郑和航海图复制件，标注了七十多个古地名。"),
    ("都江堰维护", "都江堰岁修工程完工，飞沙堰泄洪能力恢复到设计值。"),
    ("龙门石窟修复", "龙门石窟奉先寺数字化修复完成，卢舍那大佛细节完整留存。"),
    ("苏绣针法", "苏绣研究所整理出四十六种针法谱系，建立传承人档案。"),
    ("三星堆青铜", "三星堆新出土青铜神坛完成修复，展陈方案由蜀源博物馆设计。"),
    ("王澍建筑", "王澍设计的富春山馆获得亚洲建筑奖，材料使用回收青砖。"),
    ("黄公望画作", "黄公望《富春山居图》高清扫描件在之江大学博物馆展出。"),
    ("李冰治水", "水利史馆展示李冰治水的杩槎工艺复原模型。"),
    ("龙泉青瓷", "龙泉青瓷烧制技艺传承基地招收第三十二期学徒。"),
    ("徽州木雕", "徽州木雕数字档案收录了两千三百件作品的三维模型。"),
]

#: 长文档片段（150 字以上）
_LONG_FRAGMENT_DOCS: list[tuple[str, str]] = [
    (
        "检索协议设计说明",
        "检索协议设计说明：整个召回流程分为查询解释、水位解析、并行候选召回、规范回表核查、"
        "融合与去重、证据与冲突扩展、排序与预算、上下文组装八个阶段。每个阶段的中间结果都"
        "必须记录到检索轨迹中，包括召回通道、过滤原因、扩展边、选中理由与预算省略清单。"
        "同一逻辑水位保证包内证据来自一致快照，任何低于共同水位的通道都会被禁用并标记降级。",
    ),
    (
        "删除传播流程",
        "删除传播流程：授权删除请求被批准后，删除工作者按选择器展开目标，包括材料、片段、"
        "声明、声明版本与来源。投影中的词法文档与向量行需要同步清除，上下文包通过结构化引用"
        "定位包含被删对象的副本并清理正文。墓碑只保留目标令牌与时间，不得保留可搜索正文或"
        "可逆哈希。清理过程必须幂等续跑，未完成的删除请求不得报告成功。",
    ),
    (
        "信念汇总算法",
        "信念汇总算法：信念修订从证据极性、直接性、来源组独立性与断言状态出发，更新认知状态、"
        "核验状态与可用性三个维度。同源转载的多条证据归入同一来源组，不重复放大支持强度。"
        "已撤回或被隔离的断言不计入汇总。任何汇总结果都必须能追溯到具体证据链接与原始片段，"
        "禁止把模型整理的内容直接回写为新的独立证据。",
    ),
    (
        "影子评估说明",
        "影子评估说明：影子模式在隔离环境中回放历史任务，对比基线与候选策略的效用、信任、"
        "稳定性与成本指标。影子数据不得回写规范账本，也不得参与正式检索的候选召回。"
        "评估报告必须包含样本量、失败任务、缺失结果与顺序置换的影响，不允许只保存最佳运行。"
        "影子存储有独立的保留期限，到期由清理任务删除。",
    ),
    (
        "演化控制面",
        "演化控制面：演化提案由触发器产生，经过校验、影响分析、评估与双面板门禁批准后原子提交。"
        "提交前必须重新核对基线，基线变化则返回冲突并重新评估。高风险操作需要人工批准，"
        "且不允许绕过固定断言与权限上限。逆转协议保留补偿线索，逆转事件重复投递时返回原结果。",
    ),
    (
        "加密与密钥管理",
        "加密与密钥管理：证据正文使用信封加密，数据加密密钥由密钥提供者包装，密钥销毁后"
        "密文不可恢复。密钥提供者支持环境变量、系统钥匙串与未来的服务化密钥管理三种形态。"
        "销毁必须留下销毁证明，包含时间、操作者与审计标识。备份中的密文同样受销毁策略约束。",
    ),
    (
        "投影重建手册",
        "投影重建手册：投影重建采用蓝绿策略，新版本在独立投影版本下构建，构建期间旧版本继续"
        "服务。构建完成后校验索引存在性、对象计数、墓碑不复活与召回自检，全部通过才切换读取别名。"
        "切换后保留旧版本一个观察窗，出现问题可立即回切。重建不得修改规范历史，只重建读取模型。",
    ),
    (
        "运维故障手册",
        "运维故障手册：投影落后时优先扩容工作者并检查毒任务；基线冲突增多时核对并发写入者与"
        "锁定顺序；来源污染时隔离来源并重算受影响信念；删除残留时按结构化引用续跑清理；"
        "存储超预算时先清理过期上下文包与轨迹，再考虑压缩摘要。所有处置都要记录变更与影响。",
    ),
]

#: Tombstone 过滤样例（expected_filtered 专用，不出现在其他查询的期望里）
_FILTERED_DOCS: list[tuple[str, str]] = [
    ("已删除的容量纪要", "容量纪要（已删除）：青梧云平台计划扩容到五千个节点，存储翻倍。"),
    ("已删除的调价通知", "调价通知（已删除）：澜舟科技全线产品降价百分之二十，立即生效。"),
]


def _conflict_docs() -> list[BenchmarkDoc]:
    docs: list[BenchmarkDoc] = []
    for i, (subject, predicate, text_a, text_b) in enumerate(_CONFLICT_PAIRS, start=1):
        pair = f"{i:02d}"
        docs.append(
            BenchmarkDoc(
                doc_id=f"d_conf_{pair}_a",
                title=f"{subject}{predicate}（条件一）",
                text=text_a,
                category=CATEGORY_CONFLICT,
                as_claim=True,
                subject_key=subject,
                predicate=predicate,
            )
        )
        docs.append(
            BenchmarkDoc(
                doc_id=f"d_conf_{pair}_b",
                title=f"{subject}{predicate}（条件二）",
                text=text_b,
                category=CATEGORY_CONFLICT,
                as_claim=True,
                subject_key=subject,
                predicate=predicate,
            )
        )
    return docs


def _counter_docs() -> list[BenchmarkDoc]:
    docs: list[BenchmarkDoc] = []
    for i, (subject, topic, text_pos, text_neg) in enumerate(_COUNTER_PAIRS, start=1):
        pair = f"{i:02d}"
        docs.append(
            BenchmarkDoc(
                doc_id=f"d_cnt_{pair}_pos",
                title=f"{subject}{topic}（正向）",
                text=text_pos,
                category=CATEGORY_COUNTEREVIDENCE,
                as_claim=True,
                subject_key=subject,
                predicate=topic,
            )
        )
        docs.append(
            BenchmarkDoc(
                doc_id=f"d_cnt_{pair}_neg",
                title=f"{subject}{topic}（反证）",
                text=text_neg,
                category=CATEGORY_COUNTEREVIDENCE,
                as_claim=False,
            )
        )
    return docs


def _simple_docs(
    prefix: str, category: str, rows: list[tuple[str, str]]
) -> list[BenchmarkDoc]:
    return [
        BenchmarkDoc(
            doc_id=f"{prefix}_{i:02d}",
            title=title,
            text=text,
            category=category,
        )
        for i, (title, text) in enumerate(rows, start=1)
    ]


def build_docs() -> tuple[BenchmarkDoc, ...]:
    docs: list[BenchmarkDoc] = []
    docs += _conflict_docs()
    docs += _counter_docs()
    docs += _simple_docs("d_mix", CATEGORY_MIXED_ENTITY, _MIXED_ENTITY_DOCS)
    docs += _simple_docs("d_en", CATEGORY_ENGLISH_TERM, _ENGLISH_TERM_DOCS)
    docs += _simple_docs("d_num", CATEGORY_NUMBER, _NUMBER_DOCS)
    docs += _simple_docs("d_neg", CATEGORY_NEGATION, _NEGATION_DOCS)
    docs += _simple_docs("d_pn", CATEGORY_PROPER_NOUN, _PROPER_NOUN_DOCS)
    docs += _simple_docs("d_long", CATEGORY_LONG_FRAGMENT, _LONG_FRAGMENT_DOCS)
    docs += _simple_docs("d_filter", CATEGORY_NEGATION, _FILTERED_DOCS)
    return tuple(docs)


def _conflict_queries() -> list[BenchmarkQuery]:
    queries: list[BenchmarkQuery] = []
    for i, (subject, predicate, _, _) in enumerate(_CONFLICT_PAIRS, start=1):
        pair = f"{i:02d}"
        queries.append(
            BenchmarkQuery(
                query_id=f"q_conf_{pair}",
                query=f"{subject}{predicate}",
                category=CATEGORY_CONFLICT,
                expected_key=(f"d_conf_{pair}_a",),
                expected_conflict=(f"d_conf_{pair}_b",),
            )
        )
    return queries


def _counter_queries() -> list[BenchmarkQuery]:
    queries: list[BenchmarkQuery] = []
    for i, (subject, topic, _, _) in enumerate(_COUNTER_PAIRS, start=1):
        pair = f"{i:02d}"
        queries.append(
            BenchmarkQuery(
                query_id=f"q_cnt_{pair}",
                query=f"{subject}{topic}",
                category=CATEGORY_COUNTEREVIDENCE,
                expected_key=(f"d_cnt_{pair}_pos",),
                expected_counterevidence=(f"d_cnt_{pair}_neg",),
            )
        )
    return queries


def build_queries() -> tuple[BenchmarkQuery, ...]:
    queries: list[BenchmarkQuery] = []
    queries += _conflict_queries()
    queries += _counter_queries()
    queries += [
        BenchmarkQuery(
            query_id="q_mix_01",
            query="林书言澜舟科技检索中台",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_01", "d_mix_03"),
        ),
        BenchmarkQuery(
            query_id="q_mix_02",
            query="沧海数据云岫资本融资",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_02",),
        ),
        BenchmarkQuery(
            query_id="q_mix_03",
            query="南岭智驾沈砚秋路测",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_04", "d_mix_05"),
        ),
        BenchmarkQuery(
            query_id="q_mix_04",
            query="顾长风密钥销毁证明",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_12",),
        ),
        BenchmarkQuery(
            query_id="q_mix_05",
            query="鹏城实验室句芒编译器",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_14",),
        ),
        BenchmarkQuery(
            query_id="q_mix_06",
            query="玄鸟电池南岭智驾供货协议",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_10",),
        ),
        BenchmarkQuery(
            query_id="q_en_01",
            query="pgvector HNSW 召回率",
            category=CATEGORY_ENGLISH_TERM,
            expected_key=("d_en_01", "d_en_03"),
        ),
        BenchmarkQuery(
            query_id="q_en_02",
            query="ts_rank_cd BM25 差异",
            category=CATEGORY_ENGLISH_TERM,
            expected_key=("d_en_02",),
        ),
        BenchmarkQuery(
            query_id="q_en_03",
            query="RRF 融合常数",
            category=CATEGORY_ENGLISH_TERM,
            expected_key=("d_en_04",),
        ),
        BenchmarkQuery(
            query_id="q_en_04",
            query="UUIDv7 时间有序",
            category=CATEGORY_ENGLISH_TERM,
            expected_key=("d_en_06",),
        ),
        BenchmarkQuery(
            query_id="q_num_01",
            query="P99 延迟吞吐基线",
            category=CATEGORY_NUMBER,
            expected_key=("d_num_03",),
        ),
        BenchmarkQuery(
            query_id="q_num_02",
            query="存储容量规划 PB",
            category=CATEGORY_NUMBER,
            expected_key=("d_num_02",),
        ),
        BenchmarkQuery(
            query_id="q_num_03",
            query="错误率第三季度",
            category=CATEGORY_NUMBER,
            expected_key=("d_num_04",),
        ),
        BenchmarkQuery(
            query_id="q_neg_01",
            query="自动降级不支持",
            category=CATEGORY_NEGATION,
            expected_key=("d_neg_01",),
        ),
        BenchmarkQuery(
            query_id="q_neg_02",
            query="未授权访问安全公告",
            category=CATEGORY_NEGATION,
            expected_key=("d_neg_02",),
        ),
        BenchmarkQuery(
            query_id="q_neg_03",
            query="零丢失不成立压测",
            category=CATEGORY_NEGATION,
            expected_key=("d_neg_05",),
        ),
        BenchmarkQuery(
            query_id="q_pn_01",
            query="敦煌莫高窟数字化毫米级",
            category=CATEGORY_PROPER_NOUN,
            expected_key=("d_pn_01",),
        ),
        BenchmarkQuery(
            query_id="q_pn_02",
            query="三星堆青铜神坛修复",
            category=CATEGORY_PROPER_NOUN,
            expected_key=("d_pn_10",),
        ),
        BenchmarkQuery(
            query_id="q_pn_03",
            query="龙泉青瓷烧制技艺传承",
            category=CATEGORY_PROPER_NOUN,
            expected_key=("d_pn_14",),
        ),
        BenchmarkQuery(
            query_id="q_long_01",
            query="召回流程八个阶段轨迹",
            category=CATEGORY_LONG_FRAGMENT,
            expected_key=("d_long_01",),
        ),
        BenchmarkQuery(
            query_id="q_long_02",
            query="蓝绿重建投影校验切换",
            category=CATEGORY_LONG_FRAGMENT,
            expected_key=("d_long_07",),
        ),
        BenchmarkQuery(
            query_id="q_filter_01",
            query="青梧云平台十万并发压力测试容量扩容",
            category=CATEGORY_NEGATION,
            expected_key=("d_cnt_01_pos",),
            expected_filtered=("d_filter_01",),
        ),
        BenchmarkQuery(
            query_id="q_filter_02",
            query="澜舟科技青梧云平台降价调价",
            category=CATEGORY_MIXED_ENTITY,
            expected_key=("d_mix_08",),
            expected_filtered=("d_filter_02",),
        ),
    ]
    return tuple(queries)
