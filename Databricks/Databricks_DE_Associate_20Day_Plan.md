# Databricks Certified Data Engineer - Associate
## 20-Day Strategic Study Plan

**Your Timeline:** 20 days | 1-1.5 hours/weekday | ~263 Questions  
**Total Study Hours Available:** ~14-21 hours  
**Strategy:** Concept mastery + Question pattern recognition

---

## 📊 Week Breakdown & Topic Distribution

### **WEEK 1: Foundation & Core Architecture (Days 1-5)**
*Focus: Build conceptual foundation*

#### Day 1-2: Lakehouse Fundamentals
**Core Concepts:**
- What is a Lakehouse? (Combines Data Lake + Data Warehouse benefits)
- Key difference: Single source of truth (not siloed data)
- Benefits: ACID transactions, schema enforcement, unified analytics
- How it solves organizational pain points

**Questions to Study:** ~8-10 questions on Lakehouse concepts
**30-min Session:**
- Read definitions and architecture diagrams (real Databricks docs)
- Answer practice questions focusing on "why" not just "what"
- Create a 1-page summary of Lakehouse value proposition

**Key Interview Insight:** Lakehouse solves the "siloed teams with different reports" problem by providing ONE source of truth.

---

#### Day 3-4: Delta Lake Deep Dive
**Core Concepts:**
- What is Delta Lake? (Storage layer built on Parquet)
- Storage structure: Multiple files organized in _delta_log (transaction log)
- ACID guarantees (Atomicity, Consistency, Isolation, Durability)
- Schema enforcement & evolution
- Time Travel capability

**Important Architecture Understanding:**
```
Delta Table Structure:
├── data files (Parquet format)
├── _delta_log/ (Transaction log)
│   ├── 000.json (first transaction)
│   ├── 001.json
│   └── ...
└── metadata
```

**Questions to Study:** ~12-15 questions on Delta Lake
**40-min Session:**
- Understand file organization (NOT a single file - it's a COLLECTION)
- VACUUM command removes old data files (enables time travel loss)
- DELETE, UPDATE, MERGE operations and their actual execution
- Time travel: Can you go back if VACUUM deleted files? NO!

**Critical Concept:** Delta tables store data in MULTIPLE files + metadata in _delta_log directory. This is different from a traditional database.

---

#### Day 5: Databricks Architecture Fundamentals
**Core Concepts:**
- Classic Databricks Architecture: Control Plane vs Data Plane
- Control Plane (Databricks hosted): Notebooks, web UI, job scheduling
- Data Plane (Your cloud): Worker nodes, driver node, compute
- Which components live where

**Architecture Diagram Understanding:**
```
Databricks Platform
├── CONTROL PLANE (Databricks-managed)
│   ├── Databricks Web Application
│   ├── Notebook Editor
│   ├── Job Scheduler
│   └── Metadata Store
│
└── DATA PLANE (Your AWS/Azure/GCP)
    ├── Driver Node
    ├── Worker Nodes
    └── Storage (DBFS/Cloud Storage)
```

**Questions to Study:** ~10 questions on architecture
**20-min Session:**
- Databricks web application = Control Plane
- Driver/Worker nodes = Data Plane
- JDBC data source = Data Plane (external)

**Mentor Tip:** This separation of concerns is crucial for understanding Databricks' security model and resource management.

---

### **WEEK 2: Compute, Clusters & Optimization (Days 6-10)**
*Focus: Practical compute decisions*

#### Day 6-7: Clusters, Pools & Compute Types
**Core Concepts:**
- All-Purpose Clusters: For development/ad-hoc work
- Jobs Clusters: Single-use, auto-terminate, cost-efficient
- Cluster Pools: Pre-warmed clusters for fast startup (use case: automated reports needing speed)
- Autoscaling: Dynamic node count based on workload

**Decision Matrix:**
| Scenario | Use This |
|----------|----------|
| Report needs fastest refresh time | Cluster Pools |
| Ad-hoc exploration | All-Purpose |
| Nightly ETL job | Jobs Cluster |
| SQL dashboards, high concurrency | SQL Warehouse |
| Self-serve BI, near-instant start | Serverless SQL Warehouse with Photon |

**Questions to Study:** ~15 questions on compute decisions
**40-min Session:**
- Cluster Pools pre-warm instances = faster startup
- Used for time-sensitive automated reports
- Pools don't auto-terminate; All-purpose clusters can be set to auto-terminate

**Architect's Insight:** Choose compute based on:
1. Speed requirement (Pools > All-Purpose > Jobs)
2. Cost concern (Jobs > All-Purpose > Pools)
3. Concurrency need (SQL Warehouse > All-Purpose)

---

#### Day 8: SQL Warehouses & Photon
**Core Concepts:**
- SQL Warehouse types: Classic (fixed size) vs Serverless
- Photon engine: GPU-accelerated query execution
- Autoscaling: Serverless scales automatically
- Connection string differences

**When to Use What:**
- **SQL Warehouse (Serverless) + Photon:** Self-serve BI, high concurrency SQL, unpredictable load, want best performance with minimal ops
- **SQL Warehouse (Classic):** Predictable workloads, fixed budget
- **Jobs Cluster:** Scheduled ETL, cost-conscious
- **All-Purpose:** Development, experimentation

**Questions to Study:** ~10 questions on SQL Warehouses
**30-min Session:**
- Serverless = autoscaling + no cluster management = best for dashboards
- Photon = performance acceleration = perfect for BI queries
- JDBC/ODBC drivers needed for external BI tools

---

#### Day 9-10: Git & Databricks Repos
**Core Concepts:**
- What operations CAN happen in Databricks Repos? Commit, Pull, Merge
- What MUST happen outside? Push (to remote)
- Why? Databricks Repos is read-only from git perspective
- Workflow: Clone → Edit → Commit → Push (outside DB)

**Operations Inside Databricks:**
- Commit: ✅ Yes
- Pull: ✅ Yes
- Push: ❌ No (must do outside)
- Merge: ✅ Yes (in UI)

**Questions to Study:** ~8 questions on Git operations
**25-min Session:**
- The key distinction: Databricks can't PUSH back to your git repo
- You pull from git, work in Databricks, commit locally
- Push happens from your terminal/IDE, not Databricks

**Developer Workflow:**
1. Clone repo in Databricks Repos
2. Create branch, make changes, commit in Databricks
3. Push to remote using terminal (outside Databricks)

---

### **WEEK 3: Data Design Patterns & Advanced Features (Days 11-15)**
*Focus: Architectural patterns*

#### Day 11-12: Medallion Architecture & Data Layers
**Core Concepts:**
- **Bronze Layer:** Raw data (append-only, minimal transformation)
- **Silver Layer:** Validated, normalized data (business rules applied)
- **Gold Layer:** Curated, optimized for analytics (denormalized, aggregates)

**Layer Design Patterns:**

```
BRONZE (Raw)
├── JSON files as-is
├── Append-only
└── Full history preserved

    ↓

SILVER (Validated)
├── Cleaned data
├── Business rules applied
├── Deduplication
├── Data quality checks
└── Normalized structure

    ↓

GOLD (Optimized)
├── Denormalized aggregates
├── Domain-aligned tables (weekly_sales, account_performance)
├── Optimized for BI performance
└── Materialized views
```

**Critical for BI:** Gold layer should be:
- ✅ Denormalized (fewer joins = faster queries)
- ✅ Domain-aligned (business-friendly names)
- ✅ Pre-aggregated where useful (weekly_sales)
- ❌ NOT heavily normalized (that's Silver)
- ❌ NOT raw append-only data (that's Bronze)

**Questions to Study:** ~12 questions on medallion architecture
**40-min Session:**
- When to denormalize (Gold layer for BI = yes!)
- What stays in Silver (normalized, validated)
- What purpose each layer serves

**Architect's Principle:** Each layer serves a distinct purpose. Gold doesn't do what Silver should do. If you push complex logic to Silver, Gold becomes easier to design.

---

#### Day 13: Data Quality & Governance
**Core Concepts:**
- Delta Lake schema enforcement
- Data quality validation patterns
- Handling bad records
- Expectations and constraints

**Questions to Study:** ~10 questions on data quality
**25-min Session:**
- Schema enforcement prevents bad data at ingestion
- Quality checks happen at Silver layer
- Pattern: Bronze (land all) → Silver (validate/clean) → Gold (consume)

---

#### Day 14-15: Streaming & Auto Loader
**Core Concepts:**
- Auto Loader: Cloud-native incremental data ingestion
- Format: `spark.readStream.format("cloudFiles")`
- Configuration: `cloudFiles.format` specifies data format (json, parquet, etc.)
- Handles schema inference and evolution
- Supports JSON, Parquet, CSV, etc.

**Correct Auto Loader Pattern:**
```python
spark.readStream \
  .format("cloudFiles") \
  .option("cloudFiles.format", "json") \
  .load("/path/to/files/")
```

**Common Mistakes:**
- ❌ Using `format("json")` instead of `format("cloudFiles")`
- ❌ Using `format("cloudFiles").option("format", "json")` (wrong option name)
- ❌ Missing the cloudFiles.format option

**Streaming Concepts:**
- Source: Where data comes from (cloud storage, Kafka, etc.)
- Sink: Where processed data goes
- State: For windowing and aggregations
- Checkpoints: For fault tolerance

**Questions to Study:** ~15 questions on streaming and Auto Loader
**35-min Session:**
- Auto Loader syntax patterns
- When to use structured streaming vs batch
- Micro-batch architecture
- State management for aggregations

**Real-world Scenario:** You have JSON files arriving continuously in S3/ADLS. Auto Loader checks for new files, handles schema changes, processes incrementally.

---

### **WEEK 4: Advanced Topics & Optimization (Days 16-20)**
*Focus: Performance, monitoring, and complex patterns*

#### Day 16: PySpark & SQL Operations
**Core Concepts:**
- DataFrame operations: filter, select, groupBy, agg
- Common aggregations: sum(), avg(), max(), min(), count()
- Window functions and ranking
- Joins and their performance implications
- Partitioning strategies

**PySpark Pattern - Multiple Aggregations in One Pass:**
```python
# Efficient - Single pass through data
transactions.groupBy("customer_id").agg(
    sum("amount").alias("total_amount"),
    avg("amount").alias("avg_amount"),
    max("amount").alias("max_amount")
)

# Inefficient - Multiple passes
transactions.groupBy("customer_id").sum("amount") \
    .join(transactions.groupBy("customer_id").avg("amount")) \
    .join(transactions.groupBy("customer_id").max("amount"))
```

**Questions to Study:** ~20 questions on PySpark/SQL
**40-min Session:**
- Focus on aggregation efficiency
- Understand join types and when to use them
- Window functions for ranking and running totals
- Optimization through filtering early

**Architect's Principle:** Minimize full table scans. Push filters down. Group and aggregate in single operations.

---

#### Day 17: Performance Monitoring & Debugging
**Core Concepts:**
- Spark UI: Understand stage, task, and shuffle metrics
- Job run details page: Timeline and graph views
- Metrics to watch: Shuffle read/write, spill, GC time
- Correlation: Metrics with executor resource usage
- Identifying regression: Why did job get 4x slower?

**Performance Troubleshooting Path:**
1. **Start here:** Spark UI (Jobs tab → Stages tab)
2. **Drill down:** Task metrics (shuffle, spill, GC)
3. **Correlate:** Executor CPU, memory, disk usage
4. **Identify:** Which stage regressed?
5. **Solve:** Data skew? Insufficient resources? Inefficient query?

**Key Metrics to Understand:**
- **Shuffle Read:** Data read from shuffle (network I/O)
- **Shuffle Write:** Data written to shuffle
- **Spill:** Data written to disk (slower than memory)
- **GC Time:** Garbage collection (memory pressure)

**Questions to Study:** ~8-10 questions on monitoring
**25-min Session:**
- Spark UI navigation and tabs
- Stage vs Task vs Job hierarchy
- When to look at what metric

**Common Issue Patterns:**
- High shuffle read/write = data skew or too many partitions
- High spill = insufficient memory for operations
- High GC time = memory pressure, tune partition count

---

#### Day 18: Databricks Asset Bundles & Deployment
**Core Concepts:**
- Bundle configuration in YAML
- Main file: `databricks.yml` at project root
- Includes: resources, targets, variables, environments
- Version control friendly
- Enables IaC (Infrastructure as Code)

**Bundle Structure:**
```yaml
# databricks.yml (required at root)
bundle:
  name: my-data-pipeline
  targets:
    dev:
      # dev config
    prod:
      # prod config
  
  resources:
    jobs:
      my_etl_job:
        # job definition
    
    tables:
      bronze_customers:
        # table definition
```

**Questions to Study:** ~6-8 questions on bundles
**20-min Session:**
- Bundle purpose: Single version-controlled deployment unit
- databricks.yml is the main config file
- Targets for different environments
- Resources as code (jobs, tables, etc.)

---

#### Day 19: Unity Catalog & Governance
**Core Concepts:**
- Three-level namespace: Catalog.Schema.Table
- Data governance at enterprise scale
- Access control (ACLs)
- Data lineage
- Governed tables for analytics

**Unity Catalog Hierarchy:**
```
Catalog (Organization)
├── Schema (Database)
│   ├── Table
│   ├── View
│   ├── Managed Table
│   └── External Table
└── Schema
    └── ...
```

**Governance Benefits:**
- Centralized access control
- Data lineage tracking
- Table-level and column-level security
- Self-serve BI with governed access

**Questions to Study:** ~12 questions on Unity Catalog
**30-min Session:**
- Namespace structure and naming
- When to use managed vs external tables
- Access control patterns
- Lineage and impact analysis

**For Self-serve BI with High Concurrency:**
- Governed tables in Unity Catalog
- SQL Warehouse (Serverless) with Photon
- Enables hundreds of users on secure, fast infrastructure

---

#### Day 20: Final Review & Practice Exam Simulation
**Strategy:**
- Take a full practice test (pick 30-40 random questions)
- Review answers focusing on why, not just correctness
- Re-read explanations for wrong answers
- Note any weak concept areas

**Final Review Checklist:**
- [ ] Lakehouse vs Data Lake vs Data Warehouse differences
- [ ] Delta Lake file organization and VACUUM consequences
- [ ] Databricks architecture (Control Plane vs Data Plane)
- [ ] Cluster types and when to use each
- [ ] Medallion architecture layers and their purposes
- [ ] Auto Loader syntax and streaming concepts
- [ ] PySpark aggregation patterns
- [ ] Spark UI navigation for performance debugging
- [ ] Unity Catalog three-level namespace
- [ ] SQL Warehouse Serverless + Photon for BI

---

## 📚 Study Session Structure (45-60 minutes optimal)

### **Recommended Format:**
1. **10 min:** Read concept explanation (use Databricks docs)
2. **5 min:** Look at architecture diagrams/examples
3. **20-30 min:** Answer 5-10 practice questions
4. **10 min:** Analyze wrong answers - understand the "why"
5. **5-10 min:** Summarize key learnings (write 2-3 bullet points)

### **Active Learning Techniques:**
- **Teach-back method:** Explain each concept to yourself as if teaching someone
- **Question mapping:** For each question type, understand what concept it tests
- **Error analysis:** Wrong answer? Research the concept deeper
- **Scenario-based thinking:** "When would I choose this in real projects?"

---

## 🎯 What Examiners Really Test

The exam isn't just about "knowing facts" - it's about architectural thinking:

1. **Lakehouse Philosophy:** Solving data silos through unified platforms
2. **Trade-offs:** Speed vs Cost, Normalization vs Query Performance
3. **Right Tool:** Matching compute type to business need
4. **Patterns:** Data layers, design patterns, best practices
5. **Practical Issues:** Performance bottlenecks, troubleshooting approaches

**Red Flags in Answers:**
- ❌ "Pick the most comprehensive tool" → Not always right
- ❌ "Pick the cheapest option" → Not always right  
- ❌ "Pick the most complex architecture" → Overengineering
- ✅ "Pick the option that SOLVES the specific problem"

---

## 💡 Exam Day Confidence Builders

### **Things You WILL See:**
- Scenario-based questions (not simple fact questions)
- Multi-part problems (identify issue → choose solution)
- Trade-off questions (speed vs cost, simplicity vs flexibility)
- Architecture questions (design patterns, layering)

### **Your Advantage with 20 Days:**
- ✅ Time to understand concepts, not just memorize
- ✅ Ability to see patterns across 263 questions
- ✅ Practice with real scenarios multiple times
- ✅ Confidence in architectural thinking

### **Pre-Exam Tips:**
- Take 2-3 full-length practice tests in final 3 days
- Focus on questions you got wrong (not just right ones)
- Sleep well night before (your brain needs rest for recall)
- Read questions carefully (many wrong answers are close to right)

---

## 🔄 Adaptive Study (Adjust Based on Progress)

**Week 1 Complete? Self-assess:**
- Can you explain lakehouse without notes? Continue.
- Still fuzzy? Add 2 extra sessions on these concepts.

**Week 2 Complete? Self-assess:**
- Can you make compute decisions for 5 different scenarios? Continue.
- Confused about which cluster type? Drill deeper.

**Week 3 Complete? Self-assess:**
- Can you design a medallion architecture for a new data source? Continue.
- Unclear about layer purposes? Review patterns.

---

## 📱 Quick Reference Sheets (Create These)

### **Sheet 1: Compute Decision Matrix**
| Scenario | Choice | Why |
|----------|--------|-----|
| Fast automated report | Cluster Pools | Pre-warmed |
| SQL dashboards (high concurrency) | Serverless SQL Warehouse + Photon | Auto-scaling + performance |
| Nightly ETL | Jobs Cluster | Auto-terminate, cost |
| Ad-hoc analysis | All-Purpose | Persistent, flexible |

### **Sheet 2: Data Layer Purposes**
| Layer | Purpose | Format | Joins |
|-------|---------|--------|-------|
| Bronze | Land raw | Multiple formats | None |
| Silver | Validate & normalize | Tables | Some |
| Gold | Serve analytics | Denormalized | Minimized |

### **Sheet 3: Delta Lake Commands**
| Operation | Syntax | Effect |
|-----------|--------|--------|
| Delete rows | DELETE FROM table WHERE condition | Removes rows |
| Update rows | UPDATE table SET col = val WHERE condition | Modifies rows |
| Time travel | SELECT * FROM table@v0 | Read old version |
| VACUUM | VACUUM table | Delete old files |

---

## 🏁 Success Metrics

**By Day 20, you should be able to:**
- [ ] Score 80%+ on random 30-question practice tests
- [ ] Explain any architecture decision with clear trade-offs
- [ ] Debug performance issues using Spark UI
- [ ] Design data pipelines using medallion pattern
- [ ] Choose optimal compute for any scenario
- [ ] Understand Delta Lake deeply (not just surface-level)

**Your Goal:** Not just pass the exam, but become a confident Databricks Data Engineer.

---

## 🎓 Mentor's Final Advice

1. **Don't memorize, understand:** Architecture questions test thinking, not rote facts
2. **Connect concepts:** Lakehouse → Delta Lake → Medallion → Performance = all linked
3. **Practice with intention:** Each question teaches a decision pattern
4. **Review thoroughly:** Wrong answers teach more than right ones
5. **Stay consistent:** 1 hour daily beats 5 hours once a week

**Your timeline is realistic. You have enough time to build mastery, not just pass.**

---

*Created: Your personalized Databricks Data Engineer path*  
*Prepared by: Your AI Mentor & Tech Architect*  
*Level: Associate | Format: 20-Day | Medium: Practice QA + Concepts*
