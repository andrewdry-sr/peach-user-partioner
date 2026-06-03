# SQL Examples for Peach User Partitioner

**Business metric guidance:**
- **Product Habit Rate (DAU/MAU)**
  - Worse value (Under 10%): Typical for stagnant news periods or seasonal lows (e.g., peak summer). Users only visit passively for major breaking news and do not interact daily. There is very little community activity, search queries, or feature usage on the platform.
  - Good value (15% – 25%): Very strong for public service apps. This is reached during steady informational periods or standard broadcasting seasons when daily habits are well-established through daily formats (like morning news updates or daily podcasts).
  - Extreme/Warning (Over 30%): Indicates a major national crisis, breaking news event, or election peak (Emergency FOMO). The user base surges for live streams, which can overload server capacity and cause video streaming latencies or app crashes.
- **Feature Engagement Frequency (WAU/MAU)**
  - Worse value (Under 30%): Low weekly activity. Audiences are disengaged with the weekly content catalogue, and there is minimal saving of shows, watchlist interaction, or repeat visits to weekly recurring programs.
  - Good value (45% – 60%): A healthy, stable base of loyal citizens who use the platform as a weekly routine, tuning into regular weekly series, weekend entertainment, or deep-dive investigative journalism pieces.
- **User Velocity (WoW Growth)**
  - Worse value (Negative growth, e.g., -5% to -20%): The active audience shrinks week over week. A clear sign that a specific major program or event coverage has ended, or that a newly deployed app update has caused critical bugs that drive users away.
  - Good value (Stable growth, +5% to +15%): The platform's reach is growing organically at a healthy pace, often driven by a new seasonal content release or successful marketing of a major documentary series.
  - Extreme/Warning (Over +30% in one week): Explosive growth. This usually happens during sudden societal crises or major viral events. While positive for immediate public reach, it places extreme technical stress on the infrastructure (CDN and API gateways) and is usually followed by a sharp drop-off once the event settles.
- **Onboarding Friction Rate (Cohort Retention W1)**
  - Worse value (Under 5%): New users who download the app or create a profile view only a single video or article and then become completely inactive. This indicates onboarding bugs, frustrating sign-up UX, or that the landing page content failed to capture interest.
  - Good value (15% – 25%): That every fourth or fifth new user continues to consume content the following week indicates a genuine long-term audience conversion. It shows that the initial user experience successfully converted a casual visitor into a regular consumer of public service media.


## DuckDB example for DAU/WAU/MAU

**Formulas:**
$$Avg\_DAU = \frac{1}{n} \sum_{i=1}^{n} DAU_i$$
$$Growth\% = \frac{Avg\_DAU_{current} - Avg\_DAU_{previous}}{Avg\_DAU_{previous}} \times 100$$

Where:
- $Avg\_DAU$ = average daily active users over period
- $n$ = number of days/hours in the period
- $Growth\%$ = percentage change comparing current period average to previous period average

The hourly user records are easiest to query directly from the `user` partition.
Example DuckDB session:

```sql
INSTALL httpfs;
LOAD httpfs;
SET s3_access_key_id='YOUR_AWS_KEY';
SET s3_secret_access_key='YOUR_AWS_SECRET';
SET s3_session_token='YOUR_AWS_TOKEN';
SET s3_region='eu-west-1';

CREATE VIEW hourly_users AS
SELECT
  hour,
  user_id
FROM read_json_auto(
  's3://<bucket>/events_by_type/user/**/*.json.gz',
  union_by_name=true
),
UNNEST(user_ids) AS t(user_id);

SELECT
  hour,
  COUNT(DISTINCT user_id) AS dau
FROM hourly_users
GROUP BY hour
ORDER BY hour;
```

## Querying daily unique-user files

**Formulas:**
$$Avg\_DAU = \frac{1}{n} \sum_{i=1}^{n} DAU_i$$
$$Growth\% = \frac{Avg\_DAU_{current\ period} - Avg\_DAU_{previous\ period}}{Avg\_DAU_{previous\ period}} \times 100$$

Where:
- $Avg\_DAU$ = average distinct active users per day
- $n$ = number of days in the period
- $Growth\%$ = percentage change in average DAU between periods

Use the daily user partition for fast day-level DAU and retention without re-aggregating hourly files.
Example daily read:

```sql
CREATE VIEW daily_users AS
SELECT
  date,
  user_id
FROM read_json_auto(
  's3://<bucket>/events_by_type/user/daily/**/*.json.gz',
  union_by_name=true
),
UNNEST(user_ids) AS t(user_id);

SELECT
  date,
  COUNT(DISTINCT user_id) AS dau
FROM daily_users
GROUP BY date
ORDER BY date;
```

### Computing WAU/MAU from hourly data

**Formulas:**
$$Avg\_WAU = \frac{1}{n} \sum_{i=1}^{n} WAU_i \text{ where } WAU_i = |\{user\_id \text{ active in past 7d from hour } i\}|$$
$$Avg\_MAU = \frac{1}{n} \sum_{i=1}^{n} MAU_i \text{ where } MAU_i = |\{user\_id \text{ active in past 30d from hour } i\}|$$
$$WAU\/MAU\text{ Engagement Ratio} = \frac{Avg\_WAU}{Avg\_MAU} \times 100$$
$$Growth\% = \frac{Avg\_WAU_{current} - Avg\_WAU_{previous}}{Avg\_WAU_{previous}} \times 100$$

Where:
- $Avg\_WAU$ = average weekly active users
- $Avg\_MAU$ = average monthly active users
- Engagement Ratio shows what % of monthly users engage weekly
- $Growth\%$ = week-over-week growth in average WAU

To compute WAU/MAU, convert the `date` field to a date type and apply rolling-window filters:

```sql
WITH hour_ts AS (
  SELECT
    hour,
    CAST(STRPTIME(hour, '%Y-%m-%dT%H') AS TIMESTAMP) AS hour_ts,
    user_id
  FROM hourly_users
)
SELECT
  hour,
  COUNT(DISTINCT user_id) AS dau,
  COUNT(DISTINCT user_id) FILTER (
    WHERE hour_ts >= hour_ts - INTERVAL '7 days'
  ) AS wau,
  COUNT(DISTINCT user_id) FILTER (
    WHERE hour_ts >= hour_ts - INTERVAL '30 days'
  ) AS mau
FROM hour_ts
GROUP BY hour, hour_ts
ORDER BY hour;
```

### Computing DAU/WAU/MAU and Week-over-Week (WoW) for a specific hour

**Formulas:**
$$Avg\_DAU_{current} = \frac{1}{n} \sum_{h \in current\ week} DAU_h$$
$$Avg\_DAU_{previous} = \frac{1}{n} \sum_{h \in previous\ week} DAU_h$$
$$WoW\ Growth\% = \frac{Avg\_DAU_{current} - Avg\_DAU_{previous}}{Avg\_DAU_{previous}} \times 100$$
$$Avg\ WoW\Delta = Avg\_DAU_{current} - Avg\_DAU_{previous}$$

Where:
- $Avg\_DAU_{current}$ = average DAU for current week
- $Avg\_DAU_{previous}$ = average DAU for previous week (same hours)
- $WoW\ Growth\%$ = week-over-week percentage growth
- $Avg\ WoW\Delta$ = absolute average growth

To compute DAU/WAU/MAU and Week-over-Week (WoW) for a specific hour, use a single hour filter and compare the current hour to the same hour one week earlier:

```sql
WITH hourly_users AS (
  SELECT
    hour,
    user_id
  FROM read_json_auto(
    's3://<bucket>/events_by_type/user/**/*.json.gz',
    union_by_name=true
  ),
  UNNEST(user_ids) AS t(user_id)
),
hour_ts AS (
  SELECT
    hour,
    CAST(STRPTIME(hour, '%Y-%m-%dT%H') AS TIMESTAMP) AS hour_ts,
    user_id
  FROM hourly_users
),
current_hour AS (
  SELECT *
  FROM hour_ts
  WHERE hour = '2026-06-02T13'
),
previous_week AS (
  SELECT *
  FROM hour_ts
  WHERE hour = '2026-05-26T13'
)
SELECT
  ch.hour AS target_hour,
  COUNT(DISTINCT ch.user_id) AS dau,
  COUNT(DISTINCT pw.user_id) AS dau_same_hour_last_week,
  COUNT(DISTINCT ch.user_id) - COUNT(DISTINCT pw.user_id) AS wow_delta,
  CASE
    WHEN COUNT(DISTINCT pw.user_id) = 0 THEN NULL
    ELSE ROUND(100.0 * (COUNT(DISTINCT ch.user_id) - COUNT(DISTINCT pw.user_id)) / COUNT(DISTINCT pw.user_id), 2)
  END AS wow_pct
FROM current_hour ch
LEFT JOIN previous_week pw
  ON ch.user_id = pw.user_id
GROUP BY ch.hour;
```

## Example: 1d and 7d retention from daily cohorts

**Formulas:**
$$Avg\_Retention_{1d}\% = \frac{1}{m} \sum_{cohorts} \frac{|cohort \cap active_{d+1}|}{|cohort|} \times 100$$
$$Avg\_Retention_{7d}\% = \frac{1}{m} \sum_{cohorts} \frac{|cohort \cap active_{d+7}|}{|cohort|} \times 100$$
$$Retention\ Growth\% = \frac{Avg\_Ret_{current\ period} - Avg\_Ret_{previous\ period}}{Avg\_Ret_{previous\ period}} \times 100$$

Where:
- $m$ = number of cohorts in the period
- $Avg\_Retention_{1d}\%$ = average 1-day retention rate across cohorts
- $Avg\_Retention_{7d}\%$ = average 7-day retention rate across cohorts
- $Retention\ Growth\%$ = change in average retention comparing periods

```sql
WITH daily_users AS (
  SELECT
    CAST(STRPTIME(SUBSTR(hour, 1, 10), '%Y-%m-%d') AS DATE) AS event_day,
    user_id
  FROM read_json_auto(
    's3://<bucket>/events_by_type/user/**/*.json.gz',
    union_by_name=true
  ),
  UNNEST(user_ids) AS t(user_id)
),
cohort AS (
  SELECT DISTINCT user_id
  FROM daily_users
  WHERE event_day = DATE '2026-06-01'
),
retention_1d AS (
  SELECT COUNT(DISTINCT du.user_id) AS retained_1d
  FROM cohort c
  JOIN daily_users du
    ON c.user_id = du.user_id
   AND du.event_day = DATE '2026-06-02'
),
retention_7d AS (
  SELECT COUNT(DISTINCT du.user_id) AS retained_7d
  FROM cohort c
  JOIN daily_users du
    ON c.user_id = du.user_id
   AND du.event_day = DATE '2026-06-08'
)
SELECT
  (SELECT COUNT(*) FROM cohort) AS cohort_size,
  (SELECT retained_1d FROM retention_1d) AS retained_1d,
  (SELECT retained_7d FROM retention_7d) AS retained_7d,
  ROUND(100.0 * (SELECT retained_1d FROM retention_1d) / (SELECT COUNT(*) FROM cohort), 2) AS pct_retained_1d,
  ROUND(100.0 * (SELECT retained_7d FROM retention_7d) / (SELECT COUNT(*) FROM cohort), 2) AS pct_retained_7d;
```

This approach is the correct way to compare daily retention and 7-day retention using the same data source. If you want to compare retention across windows consistently, keep the base cohort definition consistent and compare the return rate after `1d` and after `7d`.

## Example: Cohort retention W1 from daily cohorts

**Formulas:**
$$Avg\_W1\% = \frac{1}{n} \sum_{cohorts} \frac{|cohort \cap active_{d+7}|}{|cohort|} \times 100$$
$$W1\ Growth\% = \frac{Avg\_W1_{current\ month} - Avg\_W1_{previous\ month}}{Avg\_W1_{previous\ month}} \times 100$$

Where:
- $n$ = number of cohorts (acquisition days) in the period
- $Avg\_W1\%$ = average week-1 retention across all cohorts
- $W1\ Growth\%$ = change in average W1 retention comparing months (onboarding quality trend)

```sql
WITH daily_users AS (
  SELECT
    CAST(STRPTIME(date, '%Y-%m-%d') AS DATE) AS event_day,
    user_id
  FROM read_json_auto(
    's3://<bucket>/events_by_type/user/daily/**/*.json.gz',
    union_by_name=true
  ),
  UNNEST(user_ids) AS t(user_id)
),
base_cohort AS (
  SELECT DISTINCT user_id
  FROM daily_users
  WHERE event_day = DATE '2026-06-01'
),
retained_w1 AS (
  SELECT COUNT(DISTINCT du.user_id) AS retained_w1
  FROM base_cohort c
  JOIN daily_users du
    ON c.user_id = du.user_id
   AND du.event_day = DATE '2026-06-08'
)
SELECT
  (SELECT COUNT(*) FROM base_cohort) AS cohort_size,
  (SELECT retained_w1 FROM retained_w1) AS retained_w1,
  ROUND(100.0 * (SELECT retained_w1 FROM retained_w1) / (SELECT COUNT(*) FROM base_cohort), 2) AS pct_retained_w1;
```

Use `W1` to measure the share of users in a base cohort who return exactly one week later. For daily cohorts, `W1` typically compares `event_day` to `event_day + 7`.

## Example: day-level WoW for a specific date

**Formulas:**
$$Avg\_DAU_{current\ week} = \frac{1}{7} \sum_{d \in current\ week} DAU_d$$
$$Avg\_DAU_{previous\ week} = \frac{1}{7} \sum_{d \in previous\ week} DAU_d$$
$$WoW\ Growth\% = \frac{Avg\_DAU_{current\ week} - Avg\_DAU_{previous\ week}}{Avg\_DAU_{previous\ week}} \times 100$$
$$Avg\ WoW\Delta = Avg\_DAU_{current\ week} - Avg\_DAU_{previous\ week}$$

Where:
- $Avg\_DAU_{current\ week}$ = average daily active users for current week
- $Avg\_DAU_{previous\ week}$ = average daily active users for previous week (same calendar day)
- $WoW\ Growth\%$ = week-over-week average growth percentage

```sql
WITH daily_users AS (
  SELECT
    CAST(STRPTIME(SUBSTR(hour, 1, 10), '%Y-%m-%d') AS DATE) AS event_day,
    user_id
  FROM read_json_auto(
    's3://<bucket>/events_by_type/user/**/*.json.gz',
    union_by_name=true
  ),
  UNNEST(user_ids) AS t(user_id)
),
day_users AS (
  SELECT DISTINCT event_day, user_id
  FROM daily_users
),
current_day AS (
  SELECT *
  FROM day_users
  WHERE event_day = DATE '2026-06-08'
),
previous_week_day AS (
  SELECT *
  FROM day_users
  WHERE event_day = DATE '2026-06-01'
)
SELECT
  '2026-06-08' AS target_day,
  COUNT(DISTINCT current_day.user_id) AS dau,
  COUNT(DISTINCT previous_week_day.user_id) AS dau_last_week_same_day,
  COUNT(DISTINCT current_day.user_id) - COUNT(DISTINCT previous_week_day.user_id) AS wow_delta,
  CASE
    WHEN COUNT(DISTINCT previous_week_day.user_id) = 0 THEN NULL
    ELSE ROUND(100.0 * (COUNT(DISTINCT current_day.user_id) - COUNT(DISTINCT previous_week_day.user_id)) / COUNT(DISTINCT previous_week_day.user_id), 2)
  END AS wow_pct
FROM current_day
LEFT JOIN previous_week_day
  ON current_day.user_id = previous_week_day.user_id;
```
