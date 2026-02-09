# Lab 07 Instructor Guide: Building Data Pipelines with Apache Airflow

**Duration:** 60 minutes  
**Format:** Hands-on Lab

---

## Lab Overview

This lab has students build and run Airflow DAGs in a local environment. They'll experience the full workflow: writing DAGs, observing execution in the UI, handling failures, and performing backfills.

---

## Pre-Lab Checklist

### For Local Airflow Setup

- [ ] Python 3.8-3.11 installed (Airflow 2.7 compatibility)
- [ ] pip available for package installation
- [ ] At least 4GB RAM available
- [ ] Ports 8080 available (for webserver)
- [ ] Students have terminal/command line access

### Quick Environment Test

```bash
python --version  # Should be 3.8-3.11
pip --version
```

### Common Setup Issues

| Issue | Solution |
|-------|----------|
| Airflow installation fails | Use the constraints file as shown in lab |
| Port 8080 in use | Kill other processes or use `airflow webserver -p 8081` |
| Database initialization fails | Delete `airflow.db` and run `airflow db init` again |
| DAG not appearing | Check for Python syntax errors, wait 30s, refresh UI |

---

## Time Allocation

| Part | Duration | Focus |
|------|----------|-------|
| Part 0: Setup | 10 min | Environment setup |
| Part 1: First DAG | 15 min | Basic DAG structure |
| Part 2: Sales Pipeline | 20 min | Realistic ETL with parallel tasks |
| Part 3: Failures | 10 min | Retry behavior, manual recovery |
| Part 4: Backfills | 10 min | Historical reprocessing |
| Part 5: Cleanup | 5 min | Stop services, review |

**Note:** Setup time varies. If students have issues, pair them with someone who succeeded.

---

## Part-by-Part Guidance

### Part 0: Environment Setup (10 min)

**Instructor Actions:**
- Demo the setup process on your screen
- Have a backup plan (cloud Airflow or pre-configured VM)
- Walk around to help students with issues

**Common Issues:**
- **Constraint file version mismatch:** Ensure Python version matches constraint file
- **Permission errors:** May need `pip install --user` on some systems
- **Slow installation:** Airflow has many dependencies; be patient

**Fallback Options:**
1. Pre-configured Docker container
2. Shared cloud Airflow environment
3. Pair students who can't install with those who can

---

### Part 1: Your First DAG (15 min)

**Key Points to Emphasize:**
- **DAGs must be `.py` files** — Airflow imports Python files, not notebooks
- DAG file location matters (`~/airflow-lab/dags/`)
- Airflow scans for DAGs periodically (30-60 seconds)
- Use "Trigger DAG" for manual runs
- Logs are available in the UI

**Why `.py` and Not Notebooks:**
Students may ask why we're not using Jupyter notebooks. Explain:
> "Airflow's scheduler imports Python files to discover DAGs. It doesn't execute notebooks. In production, all DAGs are `.py` files in a `dags/` folder — this is the industry standard."
**Verification:**
- All three tasks show green in Graph view
- Log output shows expected print statements

---

### Part 2: Sales Pipeline DAG (20 min)

**Key Points to Emphasize:**
- Parallel tasks: `validate >> [transform_sales, transform_products]`
- Both transforms can run simultaneously
- Load task waits for BOTH transforms to complete

**Discussion Prompt:**
> "Why do we run transforms in parallel but load sequentially?"

*Answer: Transforms are independent; load needs all transforms complete.*

**Visual Aid:**
Show the Graph view and point out:
- Color coding (green = success, yellow = running)
- Task timing information
- Click path to logs

---

### Part 3: Handling Failures (10 min)

**Key Points to Emphasize:**
- Retries happen automatically based on configuration
- Downstream tasks wait (don't fail immediately)
- Manual intervention via "Clear" button
- Logs show retry attempts

**Teaching Moment:**
When `sometimes_fails` is retrying:
> "Watch the retry counter. Airflow is handling this automatically — no engineer needs to wake up at 3 AM."

**If Task Never Fails:**
The random failure has a 30% success rate. If it succeeds first try, ask students to trigger again or adjust the probability in code.

---

### Part 4: Backfills (10 min)

**Key Points to Emphasize:**
- Backfills process historical dates
- Each run is independent (idempotent tasks)
- Same DAG, different logical dates
- Essential for bug fixes and late data

**Discussion Prompt:**
> "You discovered a bug that's been producing incorrect aggregations for 2 weeks. How do you fix it?"

*Answer: Fix the code, then backfill the past 2 weeks.*

**CLI vs UI:**
- CLI: Better for large date ranges
- UI: Better for single-day reprocessing

---

## Common Student Questions

### Q: Why is my DAG not appearing in the UI?
**A:** Check for Python syntax errors in the DAG file. Run `python your_dag.py` to verify no import errors. Wait 30 seconds and refresh.

### Q: What's the difference between `schedule` and `schedule_interval`?
**A:** `schedule` is the newer syntax (Airflow 2.4+). `schedule_interval` is deprecated but still works. Use `schedule`.

### Q: Why are we using `.py` files instead of notebooks?
**A:** Airflow's scheduler imports Python files from the `dags/` folder to discover DAGs. It doesn't execute notebooks. All production Airflow deployments use `.py` files — this is how the tool works.

### Q: Can I use local time instead of UTC?
**A:** Airflow uses UTC by default. You can configure timezones, but UTC is recommended for production to avoid DST issues.

### Q: How do I pass data between tasks?
**A:** Use XComs (cross-communication). This is covered in the Advanced Airflow lesson. For now, return values from Python functions are automatically pushed to XCom.

### Q: What happens if two DAG runs overlap?
**A:** Controlled by `max_active_runs`. Set to 1 to prevent overlap, or higher to allow parallel runs for different dates.

---

## Stretch Goal Guidance

### Stretch 1: Email Notifications
Requires SMTP configuration in `airflow.cfg`. Skip if time is limited.

### Stretch 2: Task Documentation
Quick win — add `doc_md` parameter to any task. Shows in UI under Task Details.

### Stretch 3: Sensors
Advanced topic — sensors wait for external conditions. Good transition to Advanced Airflow lesson.

---

## Assessment Criteria

| Criterion | Points | Description |
|-----------|--------|-------------|
| Environment Setup | 15 | Airflow running, UI accessible |
| Hello DAG | 20 | Basic DAG runs successfully |
| Sales Pipeline | 30 | All tasks run, parallel execution works |
| Failure Handling | 20 | Observed retries, cleared failed task |
| Backfill | 15 | Performed at least one backfill |

**Total: 100 points**

---

## Wrap-Up Discussion (5 minutes)

After the lab, discuss:

1. **What surprised you about Airflow?**
   - Common: How visual the UI is, automatic retries

2. **How is this different from just running Python scripts?**
   - Answer: Dependencies explicit, retries automatic, history visible, backfills easy

3. **When would you NOT use Airflow?**
   - Answer: Simple standalone scripts, real-time/streaming (use Kafka), very small teams with minimal pipelines

---

## Post-Lab Notes

- Students who finish early should attempt stretch goals
- Collect feedback on setup difficulties for future improvements
- Note any Airflow version-specific issues

---

## Resources for Instructors

- [Airflow Official Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [Astronomer Guides](https://www.astronomer.io/guides/)
- [Common Airflow Pitfalls](https://www.astronomer.io/blog/7-common-errors-to-check-when-debugging-airflow-dag/)
