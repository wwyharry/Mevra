# ADR-0011：默认词法检索为应用侧分词 + simple text config + GIN

- **状态**：已接受（Accepted）
- **决策来源**：设计文档 2.1 核心架构决策表 ADR-0011

## 决策

默认词法检索为应用侧分词 + `simple` text config + GIN；BM25 为可选增强。

## 原因

默认路径在任意 PostgreSQL（含托管、三平台）可用；避免原生中文分词编译摩擦。

## 禁止的替代理解

- 不得把 ts_rank 称作 BM25；不得在默认部署依赖 pg_textsearch/zhparser。
