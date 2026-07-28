# Databricks Data Engineer - Quick Reference Guide
**Use this during study sessions and for last-minute review**

---

## 🎯 The 10 Most Important Concepts

### 1. **Lakehouse = Single Source of Truth**
```
PROBLEM: Data teams have different reports (siloed data)
SOLUTION: Lakehouse provides ONE source of truth
BENEFIT: All teams work from same data = consistent results

Question Pattern: "How does Lakehouse solve organizational issue?"
Answer: Both teams use same source of truth for their work
```

### 2. **Delta Lake Storage Structure**
```
❌ NOT a single file
✅ COLLECTION of files + _delta_log directory

Structure:
├── part-00001.parquet (data)
├── part-00002.parquet (data)
└── _delta_log/
    ├── 000.json (transaction 1: add data)
    ├── 001.json (transaction 2: add data)
    ├── 002.json (transaction 3: delete rows)
    └── 003.json (transaction 4: VACUUM)

KEY POINT: VACUUM deletes old data files
CONSEQUENCE: Time travel can't go before VACUUM (files gone)
```

### 3. **Cluster Type Decision Matrix**
```
Scenario: Fastest automated report refresh
→ Answer: Cluster Pools (pre-warmed = instant startup)

Scenario: Ad-hoc analysis by analyst
→ Answer: All-Purpose Cluster (persistent, flexible)

Scenario: Nightly ETL job (cost-conscious)
→ Answer: Jobs Cluster (single-use, auto-terminates)

Scenario: 100 concurrent BI dashboard users
→ Answer: SQL Warehouse Serverless + Photon
```

### 4. **Databricks Architecture: Control vs Data Plane**
```
CONTROL PLANE (Databricks-hosted, managed by Databricks)
├── ✅ Notebooks
├── ✅ Web UI
├── ✅ Job Scheduler
├── ✅ Databricks Web Application
└── ✅ Metadata Store

DATA PLANE (Your cloud account, your infrastructure)
├── ✅ Driver Node
├── ✅ Worker Nodes
├── ✅ Cloud Storage (S3/ADLS)
└── ✅ JDBC Data Source (external)

Question Pattern: "What is hosted in control plane?"
→ Answer: Databricks Web Application
```

### 5. **Medallion Architecture Layer Design**
```
BRONZE (Raw Data)
├── Store everything as-is
├── Append-only (preserve history)
├── Multiple formats OK
└── Minimal transformation

SILVER (Validated Data)  
├── Cleaned (remove nulls, duplicates)
├── Normalized structure
├── Business rules applied
├── Quality checks passed
└── Some transformations

GOLD (Analytics Ready)
├── ✅ DENORMALIZED for query speed
├── ✅ Domain-aligned (business-friendly names)
├── ✅ Pre-aggregated (weekly_sales, monthly_revenue)
├── ✅ Optimized for BI dashboards
└── ❌ NOT heavily normalized (wrong layer!)

Question Pattern: "How should Gold layer be designed for BI?"
Answer: Denormalized, domain-aligned tables with aggregates
```

### 6. **Auto Loader Syntax**
```
✅ CORRECT Pattern:
spark.readStream \
  .format("cloudFiles") \
  .option("cloudFiles.format", "json") \
  .load("/path/to/files")

❌ WRONG - Using wrong format:
spark.readStream.format("json").load("/path/")

❌ WRONG - Using wrong option name:
spark.readStream \
  .format("cloudFiles") \
  .option("format", "json") \
  .load("/path/")

KEY: format() = "cloudFiles", option() = "cloudFiles.format"
```

### 7. **Efficient PySpark Aggregations**
```
✅ EFFICIENT (Single Pass):
df.groupBy("customer_id").agg(
    sum("amount"),
    avg("amount"),
    max("amount")
)

❌ INEFFICIENT (Multiple Passes):
df.groupBy("customer_id").sum("amount") \
  .join(df.groupBy("customer_id").avg("amount")) \
  .join(df.groupBy("customer_id").max("amount"))

KEY: Use one .agg() with multiple functions = faster execution
```

### 8. **Git Operations in Databricks Repos**
```
Operations INSIDE Databricks:
✅ Commit
✅ Pull
✅ Merge

Operations OUTSIDE Databricks (terminal):
❌ Push (must happen externally)

Workflow:
1. Clone repo in Databricks (read from git)
2. Make changes (edit in Databricks)
3. Commit (save to local git)
4. Push (send to remote using terminal)

Question Pattern: "Which git operation must be outside?"
Answer: Push (Databricks Repos are read-only to git)
```

### 9. **SQL Warehouse for BI**
```
Best Setup: Serverless SQL Warehouse + Photon

WHY?
├── Serverless = Autoscaling (handles 100s of concurrent users)
├── Photon = GPU-accelerated (fast query execution)
├── Minimal ops = No cluster management needed
└── Perfect for = Self-serve BI dashboards

Comparison:
┌────────────────────┬────────────┬──────────┐
│ Scenario           │ Use This   │ Why      │
├────────────────────┼────────────┼──────────┤
│ BI dashboards, auto├ Serverless │ Scales   │
│ Predictable load   │ Classic    │ Fixed $  │
│ Experimental       │ All-Purpose│ Dev tool │
└────────────────────┴────────────┴──────────┘
```

### 10. **Performance Debugging Path**
```
"Job got 4x slower. What metrics to check?"

Starting Point: Spark UI (Jobs tab → Stages tab)

Drill Down Path:
1. Compare stage execution times (identify slow stage)
2. Check task-level metrics:
   - Shuffle Read Size (data from network)
   - Shuffle Write Size (data to shuffle)
   - Spill (overflow to disk)
   - GC Time (garbage collection)
3. Correlate with executor resources:
   - CPU usage
   - Memory usage
   - Disk usage

Common Issues:
├── High Shuffle → Data skew or too many partitions
├── High Spill → Insufficient memory, tune partition count
└── High GC → Memory pressure, free up resources

Question Pattern: "Root cause analysis for slow job?"
Answer: Start with Spark UI (Jobs and Stages tabs)
```

---

## 🔄 Decision Trees (Use These!)

### **"Which compute type should I use?"**

```
START: What's your use case?

├─ Fastest automated report startup?
│  └─ Cluster Pools ✅
│
├─ Ad-hoc analysis by data scientists?
│  └─ All-Purpose Cluster ✅
│
├─ Scheduled/recurring ETL job?
│  └─ Jobs Cluster ✅
│
├─ BI dashboards with 100+ concurrent users?
│  └─ SQL Warehouse (Serverless + Photon) ✅
│
└─ Batch processing with reproducibility?
   └─ Jobs Cluster ✅
```

### **"Where is this component hosted?"**

```
START: Which component?

├─ Notebooks?
│  └─ Control Plane (Databricks-hosted) ✅
│
├─ Driver and Worker Nodes?
│  └─ Data Plane (Your cloud) ✅
│
├─ Databricks Web Application?
│  └─ Control Plane (Databricks-hosted) ✅
│
├─ Cloud Storage (S3/ADLS)?
│  └─ Data Plane (Your cloud) ✅
│
└─ JDBC Connection to Database?
   └─ Data Plane (Your cloud) ✅
```

### **"How should I design this data layer?"**

```
START: Which layer?

├─ Bronze (Raw data):
│  ├─ Store everything as-is? ✅ YES
│  ├─ Append-only? ✅ YES
│  └─ Heavy transformations? ❌ NO
│
├─ Silver (Validated):
│  ├─ Apply business rules? ✅ YES
│  ├─ Data quality checks? ✅ YES
│  ├─ Normalize? ✅ YES
│  └─ Make it denormalized? ❌ NO
│
└─ Gold (Analytics):
   ├─ Denormalize for speed? ✅ YES
   ├─ Pre-aggregate? ✅ YES
   ├─ Keep normalized? ❌ NO
   └─ Heavily normalize? ❌ NO
```

### **"What does the code do?"**

```
DELETE FROM table WHERE age > 25;
→ Removes rows where age > 25 ✅

UPDATE table WHERE age > 25;
→ Modifies rows (but what? Incomplete in questions)

VACUUM table;
→ Deletes old data files (enables time travel loss) ✅

SELECT * FROM table@v0;
→ Time travels to version 0 ✅
```

---

## 📋 Common Question Patterns & Answers

### Pattern 1: "How does [feature] solve [problem]?"
```
Question Format:
"How does a Lakehouse alleviate data silos?"

Answer Framework:
✅ Provides single source of truth
✅ Enables unified governance
✅ Combines analytics + ML capabilities
❌ Enables autoscaling (wrong)
❌ Allows real-time collaboration (not the main solve)

Pattern: Look for option that DIRECTLY solves stated problem
```

### Pattern 2: "Which should you use for [scenario]?"
```
Question Format:
"A report needs to refresh as quickly as possible. Which?"

Answer Framework:
1. Identify constraint: Fastest possible
2. Match to feature: Cluster Pools (pre-warmed)
3. Why others wrong: All-Purpose too slow, Jobs clusters terminate

Pattern: Most specific option for stated constraint wins
```

### Pattern 3: "What's the consequence of [action]?"
```
Question Format:
"If you run VACUUM on a table, can you time travel before it?"

Answer Framework:
1. Know action consequence: VACUUM deletes old files
2. Logical outcome: If files deleted, can't read them
3. Answer: NO, can't time travel before VACUUM

Pattern: Understand cause → effect, not memorization
```

### Pattern 4: "Which code is correct for [operation]?"
```
Question Format:
"Which shows valid Auto Loader configuration?"

Answer Framework:
1. Identify operation: Auto Loader
2. Know correct syntax: format("cloudFiles") + option("cloudFiles.format")
3. Check each option against pattern
4. Pick: Option with BOTH format AND correct option

Pattern: Exact syntax matters for code questions
```

### Pattern 5: "Where is [component]?"
```
Question Format:
"Which is hosted in control plane?"

Answer Framework:
1. Know separation: Control Plane vs Data Plane
2. Control Plane = Databricks-hosted
3. Data Plane = Your infrastructure
4. Answer: Databricks components (UI, notebook, scheduler) = Control Plane

Pattern: Know the boundary between managed vs customer-managed
```

---

## ⚡ 60-Second Reviews (Use Before Exam!)

### **Review 1: Lakehouse Concept**
- Solves: Siloed data problem
- Delivers: Single source of truth
- Difference: Warehouse (query speed) + Lake (flexibility)
- **Ready? Move on**

### **Review 2: Delta Lake Files**
- Structure: Multiple files NOT single file
- Metadata: Stored in _delta_log directory
- VACUUM: Deletes old files (affects time travel)
- Time travel: Can't go before VACUUM (files gone)
- **Ready? Move on**

### **Review 3: Cluster Decision**
- Fastest: Pools (pre-warmed)
- Flexible: All-Purpose
- ETL: Jobs Cluster
- BI: SQL Warehouse Serverless
- **Ready? Move on**

### **Review 4: Architecture**
- Control Plane: Databricks web app, notebooks, scheduler
- Data Plane: Nodes, storage, external systems
- **Ready? Move on**

### **Review 5: Medallion Layers**
- Bronze: Raw, append-only
- Silver: Validated, normalized
- Gold: Denormalized, pre-aggregated
- **Ready? Move on**

### **Review 6: Auto Loader**
- Syntax: `.format("cloudFiles")`
- Option: `.option("cloudFiles.format", "json")`
- Purpose: Incremental JSON ingestion
- **Ready? Move on**

### **Review 7: Aggregation Efficiency**
- Right: Single `.agg()` with multiple functions
- Wrong: Multiple `.groupBy()` chains
- **Ready? Move on**

### **Review 8: Git Operations**
- Inside DB: Commit, Pull, Merge
- Outside DB: Push
- **Ready? Move on**

### **Review 9: BI SQL Warehouse**
- Best: Serverless + Photon
- Why: Auto-scaling + performance + low ops
- **Ready? Move on**

### **Review 10: Performance Debug**
- Start: Spark UI
- Look: Stage → Task metrics
- Check: Shuffle, spill, GC
- **Ready? Move on**

---

## 🚫 Common Wrong Answer Traps

### Trap 1: "Most Comprehensive Option"
```
Q: "Which helps with data governance?"
A: ❌ Unity Catalog (true but maybe too specific)
B: ✅ Lakehouse (solves stated problem)

Learning: Don't pick "most comprehensive," pick "solves this problem"
```

### Trap 2: "All True But One is More True"
```
Q: "What's a benefit of Lakehouse?"
✅ Provides single source of truth (primary)
✅ Enables autoscaling (secondary)
❌ Allows real-time collaboration (not primary)

Learning: Pick the BEST answer, not just a true one
```

### Trap 3: "Similar Syntax, Different Meaning"
```
❌ format("cloudFiles").option("format", "json")
✅ format("cloudFiles").option("cloudFiles.format", "json")

Learning: Exact syntax matters - watch option names carefully
```

### Trap 4: "Reversing the Logic"
```
Q: "What CANNOT be done in Databricks Repos?"
A: ❌ Commit (WRONG - can be done)
B: ✅ Push (CORRECT - must be outside)

Learning: Re-read negative questions carefully
```

### Trap 5: "Confusing Similar Concepts"
```
❌ Confusing "update table" with "insert into"
❌ Confusing "All-Purpose" with "Jobs Cluster"
❌ Confusing "Bronze" with "Silver"

Learning: Read option descriptions carefully
```

---

## ✅ Final Pre-Exam Checklist

**The Night Before:**
- [ ] Read through all 10 key concepts (5 min each)
- [ ] Do 20 practice questions
- [ ] Check 2 wrong answers (why were they wrong?)
- [ ] Sleep 8 hours

**Exam Day Morning:**
- [ ] Review decision trees (10 min)
- [ ] Do 10 quick practice questions (20 min)
- [ ] Eat well, drink water
- [ ] Don't cram new concepts

**During Exam:**
- [ ] Read question fully (don't skip words)
- [ ] Identify what it's testing (concept, decision, consequence?)
- [ ] Eliminate obviously wrong answers
- [ ] If unsure, trust your learning from patterns
- [ ] Don't second-guess initially correct answers

---

## 🎯 Success Signals (You're Ready When...)

### ✅ You Can:
- [ ] Explain Lakehouse without notes
- [ ] Draw Delta Lake file structure
- [ ] Make compute decisions for 5 scenarios
- [ ] Explain medallion layers and their purposes
- [ ] Write correct Auto Loader code
- [ ] Debug performance issues using Spark UI
- [ ] Explain Control Plane vs Data Plane
- [ ] Know which git operations happen inside/outside
- [ ] Understand when to use denormalization

### 📊 You're Scoring:
- [ ] 70-80% on practice tests = Good grasp
- [ ] 80-90% on practice tests = Strong understanding
- [ ] 90%+ on practice tests = Exam-ready

### 💪 You Feel:
- [ ] Confident about core concepts (not all details)
- [ ] Comfortable with decision-making questions
- [ ] Understand the "why" behind answers
- [ ] Can explain concepts to others

---

**Print this guide. Reference during study. Review before exam.**

*You've got this! 🚀*
