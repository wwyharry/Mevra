# ADR-0015：BM25 变体同基准对比评审结论（删除代码路径）

- **状态**：已决定（2026-11-29）
- **背景**：文档 10.4/19.9 规定 BM25 增强（pg_textsearch + 中文分词）仅在**同一中文基准上
  显著优于默认 GIN 路径**时保留，否则删除该代码路径；默认部署不安装 pg_textsearch。
- **评估环境**：本机 macOS，PostgreSQL 19（Homebrew）+ 源码编译 `pg_textsearch`
  （`shared_preload_libraries`）；**不使用 Docker**。中文分词沿用应用侧 jieba
  （normalized_text 为 token 流），BM25 索引用 `simple` text config——与 ADR-011 的
  应用侧分词一致，无需 zhparser/pg_jieba。
- **对比口径（19.5/19.9）**：zh-retrieval-v1（128 文档 / 47 查询），同一语料、同一规范
  回表与时间水位、同一向量通道与预算，仅替换词法后端；匹配语义对齐（同版本 tokenizer
  的 OR tsquery），排序分别 `ts_rank_cd` vs BM25（k1=1.2, b=0.75）。
- **结果**（`tests/evaluation/_reports/lexical_backend_compare_zh_v1.json`）：

| 指标 | GIN（ts_rank_cd） | BM25（pg_textsearch） |
| --- | --- | --- |
| 关键证据召回率 | 1.000 | 1.000 |
| 反证召回率 | 1.000 | 1.000 |
| 冲突召回率 | 1.000 | 1.000 |
| 过滤后真实召回率 | 1.000 | 1.000 |
| 平均延迟 | 57.6 ms | 62.0 ms |

- **预登记决策规则**：关键证据召回提升 ≥5pp，或召回不降且平均延迟 ≤ GIN 的 70%。
  实测：召回持平（+0.0pp），延迟比 1.078 → 未满足。
- **决定**：**删除 BM25 代码路径**（适配器分支、索引维护、启动自检与对比测试一并移除）；
  能力矩阵保持 `unavailable`，不保留「理论可达」入口。保留本报告作为评估证据。
- **复评条件**：pg_textsearch 或中文 text config 有显著改进（例如原生中文解析器 +
  明显更低延迟）时，按本 ADR 的同一基准与预登记规则重新评估；在此之前不重新引入。
- **部署说明**：默认部署（含托管 PG）不安装 pg_textsearch；如未来复评通过，需自管
  `shared_preload_libraries` 并准备可选镜像变体（3.8）。
