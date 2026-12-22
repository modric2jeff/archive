alibaba/open-code-review（简称 **OCR**）是阿里巴巴开源的 AI 代码审查工具，孵化自其内部服务数万名开发者、识别数百万缺陷的官方 AI Code Review 助手。  
它的核心设计哲学可以概括为一句话：**“确定性工程（Deterministic Engineering） × 智能体（LLM Agent）混合架构”**。

### **一、 核心思路：为什么不直接用通用 Agent 做 Code Review？**

如果直接把 Git Diff 丢给 Claude Code 等通用 Agent \+ 自然语言 Skills，在大规模工程实践中会暴露出三个致命问题：

1. **覆盖不全（漏审）**：改动文件较多时，Agent 容易“偷懒”，只挑部分文件看，遗漏关键改动。  
2. **定位漂移（行号不准）**：LLM 输出的 defect 行号或文件名经常与实际代码对不上，导致无法精准评论到具体的代码行。  
3. **质量波动（难调试）**：纯自然语言驱动的 Prompt/Skill 缺乏硬约束，提示词微调一点，输出质量就大幅波动。

**OCR 的解法是“各司其职”**：

* **确定性工程提供硬约束**：凡是**绝不能出错**的步骤（选文件、分包、规则匹配、行号定位、结果反思校验），全部由确定性的工程管道（Pipeline）控制，不交给 LLM 自由发挥。  
* **LLM Agent 负责动态决策**：把大模型的算力集中在它真正擅长的地方——**按需检索上下文、理解跨文件调用逻辑、推理潜在缺陷**。

### **二、 推荐的 Code Review 主要流程**

根据仓库文档与架构设计，OCR 支持 **Native 模式**（由 OCR 内置的审查 Agent 和管道完成）和 **Delegation 模式**（将 OCR 的管道和护栏作为 Skill 交给 Claude Code、Cursor、Codex 等外部 Agent 执行），同时除了 Diff 审查外，还支持全量文件审计（ocr scan）。  
其推荐的端到端核心审查流程如下：

```
flowchart TD
    A[Git Diff / 变更集合 或 全量目录 ocr scan] --> B[精确文件筛选 Precise File Selection]
    B --> C[智能文件打包 Smart File Bundling]
    C --> D[细粒度规则匹配 Fine-grained Rule Matching]
    
    subgraph Concurrency [并发子代理隔离上下文 Divide & Conquer]
        D --> E1[Bundle 1: 子 Agent]
        D --> E2[Bundle 2: 子 Agent]
        D --> En[Bundle N: 子 Agent]
    end
    
    subgraph AgentLoop [单个 Bundle 内部：动态上下文推理]
        E1 --> F[场景调优 Prompt + 专用 Toolset]
        F --> G[动态检索: 读全文 / 搜代码库 / 查关联变更]
        G --> H[生成候选审查意见]
    end
    
    H --> I[外部定位模块 Comment Positioning]
    E2 --> I
    En --> I
    
    I --> J[外部反思模块 Comment Reflection]
    J --> K[输出行级精准结构化审查评论]
```

### **三、 一次 Code Review 内部的运转核心机制**

当一次审查任务启动时，OCR 内部主要依赖以下 **6 个核心机制** 协同运转：

#### **1\. 精确文件筛选（Precise File Selection）**

由确定性工程逻辑解析 Git Diff（依赖 Git \>= 2.41），精确决定哪些文件需要进入审查、哪些应该被过滤（如纯生成文件、无意义变更等），从源头上避免 LLM 漏看关键改动。

#### **2\. 智能文件打包（Smart File Bundling）**

面对大型 PR 或复杂改动，OCR 不会把所有文件塞进同一个上下文窗口，而是根据 **Diff 证据和文件关联关系** 将相关文件打成一个审查单元（Bundle）——例如将 message\_en.properties 和 message\_zh.properties 打包在一起。

* 每个 Bundle 由独立的 **Sub-agent（子代理）** 处理，上下文互相隔离。  
* 采用**分治策略（Divide-and-Conquer）**，不仅天然支持**并发审查**以降低 CI 耗时，还能保证超大变更集下的审查稳定性。

#### **3\. 细粒度规则匹配（Fine-grained Rule Matching）**

相比纯自然语言写的审查指南，OCR 采用**基于模板引擎的规则匹配机制**。它会根据当前 Bundle 中文件的语言和特征，精准注入对应的审查规则（内置多语言规则集，涵盖 NPE、线程安全、XSS、SQL 注入等）。

* **效果**：让模型注意力高度集中，从源头上消除无关规则带来的信息噪声。

#### **4\. 场景调优的 Agent 工具集（Scenario-tuned Prompts & Toolset）**

OCR 的 Agent 并不是拿了一套通用的 Bash/文件工具就去跑，而是从阿里巴巴内部海量生产环境的工具调用链路（Tool-call traces）中分析提炼出来的：

* 根据**工具调用频率分布**、**单工具重复率**以及**新工具对整体调用链的影响**进行裁剪。  
* Agent 可以在审查过程中动态调用专用工具：**读取完整文件内容**、**搜索整个代码库（Repository-level context）**、**查看其他关联变更文件**，从而做出深层逻辑判断，而不是停留在表面的 Diff 逐行挑刺。

#### **5\. 外部评论定位模块（External Comment Positioning）**

将“找问题”和“定行号”解耦。大模型生成的候选评论不会直接贴到 PR 上，而是交由独立的外部定位模块进行校验与映射，确保最终输出的评论能够**精确锚定到实际的代码行**，彻底解决行号漂移问题。

#### **6\. 外部评论反思模块（External Comment Reflection）**

在输出最终结果前，独立的反思模块会对 AI 生成的审查反馈进行二次审视与过滤，系统性地提升评论的**内容准确度（Precision）**，减少误报（False Alarms），降低开发者的排查负担（Triage 成本）。