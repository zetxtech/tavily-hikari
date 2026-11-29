/// A durable authorization hold, counted alongside settled and pending credits.
/// Expiry only reclaims abandoned holds; live requests renew the lease.
const CREDIT_HOLD_TTL_SECS: i64 = 900;
const CREDIT_HOLD_RENEW_SECS: u64 = 60;

#[derive(Debug)]
pub struct CreditReservation {
    store: Arc<KeyStore>,
    id: String,
    dispatched: bool,
    renewal: tokio::task::JoinHandle<()>,
}

#[derive(Debug)]
pub enum CreditReservationOutcome {
    Reserved(CreditReservation),
    Denied(TokenQuotaVerdict),
}

impl CreditReservation {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn mark_dispatched(&mut self) {
        self.dispatched = true;
    }

    /// Release a hold after a known terminal outcome. A transferred hold is retained
    /// as an idempotency receipt, so this operation cannot undo a recorded charge.
    pub async fn release(mut self) {
        self.dispatched = true;
        self.renewal.abort();
        if let Err(err) = release_credit_hold(&self.store.pool, &self.id).await {
            eprintln!("credit reservation release failed: {err}");
        }
    }
}

impl Drop for CreditReservation {
    fn drop(&mut self) {
        self.renewal.abort();
        if !self.dispatched
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let pool = self.store.pool.clone();
            let id = self.id.clone();
            runtime.spawn(async move {
                if let Err(err) = release_credit_hold(&pool, &id).await {
                    eprintln!("credit reservation cleanup failed: {err}");
                }
            });
        }
    }
}

async fn release_credit_hold(pool: &sqlx::SqlitePool, id: &str) -> Result<(), ProxyError> {
    sqlx::query("DELETE FROM quota_credit_reservations WHERE id = ? AND auth_token_log_id IS NULL")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

impl TavilyProxy {
    /// Acquire an authorization against the pinned billing subject. The write transaction
    /// observes usage counters, pending billing entries and outstanding holds together.
    /// No transaction or subject mutex needs to span the remote operation.
    pub async fn reserve_token_credits(
        &self,
        token_id: &str,
        billing_subject: &str,
        credits: i64,
    ) -> Result<CreditReservationOutcome, ProxyError> {
        let credits = credits.max(1);
        let subject = QuotaSubject::from_billing_subject(billing_subject)?;
        let (
            id,
            usage_table,
            owner_col,
            monthly_table,
            hourly_limit,
            daily_limit,
            monthly_limit,
            account,
        ) = match &subject {
            QuotaSubject::Account(user_id) => {
                let limits = self
                    .key_store
                    .resolve_account_quota_resolution(user_id)
                    .await?
                    .effective;
                (
                    user_id.as_str(),
                    "account_usage_buckets",
                    "user_id",
                    "account_monthly_quota",
                    limits.business_calls_1h_limit,
                    limits.daily_credits_limit,
                    limits.monthly_credits_limit,
                    true,
                )
            }
            QuotaSubject::Token(token_id) => (
                token_id.as_str(),
                "token_usage_buckets",
                "token_id",
                "auth_token_quota",
                self.token_quota.hourly_limit,
                self.token_quota.daily_limit,
                self.token_quota.monthly_limit,
                false,
            ),
        };

        let mut tx = begin_immediate_sqlite_connection_with_retry(
            &self.key_store.pool,
            &self.backend_time,
            "reserve_token_credits",
            Duration::from_secs(5),
        )
        .await?;
        let now = self.backend_time.now_utc();
        let now_ts = now.timestamp();
        let minute_bucket = now_ts - now_ts % SECS_PER_MINUTE;
        let hour_start = minute_bucket - 59 * SECS_PER_MINUTE;
        let day_start = start_of_local_day_utc_ts(now.with_timezone(&Local));
        let day_end = next_local_day_start_utc_ts(day_start);
        let month_start = start_of_month(now).timestamp();

        sqlx::query("DELETE FROM quota_credit_reservations WHERE expires_at <= ?")
            .bind(now_ts)
            .execute(&mut *tx)
            .await?;

        let held: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(credits), 0) FROM quota_credit_reservations
             WHERE billing_subject = ? AND auth_token_log_id IS NULL AND expires_at > ?",
        )
        .bind(billing_subject)
        .bind(now_ts)
        .fetch_one(&mut *tx)
        .await?;
        let pending: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(business_credits), 0) FROM billing_ledger
             WHERE billing_subject = ? AND billing_state = ? AND business_credits > 0",
        )
        .bind(billing_subject)
        .bind(BILLING_STATE_PENDING)
        .fetch_one(&mut *tx)
        .await?;
        let outstanding = held.saturating_add(pending);
        // The table and column names are selected from the fixed account/token schemas above.
        let usage_sql = format!(
            "SELECT
                COALESCE(SUM(CASE WHEN granularity = ? AND bucket_start >= ? THEN count ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN granularity = ? AND bucket_start >= ? THEN count
                    WHEN granularity = ? AND bucket_start >= ? AND bucket_start < ? THEN count ELSE 0 END), 0)
             FROM {usage_table} WHERE {owner_col} = ?
             AND bucket_start >= ?"
        );
        let (hourly_used, daily_used): (i64, i64) = sqlx::query_as(&usage_sql)
            .bind(GRANULARITY_MINUTE)
            .bind(hour_start)
            .bind(GRANULARITY_DAY)
            .bind(day_start)
            .bind(GRANULARITY_HOUR)
            .bind(day_start)
            .bind(day_end)
            .bind(id)
            .bind(hour_start.min(day_start))
            .fetch_one(&mut *tx)
            .await?;
        let monthly_sql = format!(
            "SELECT COALESCE((SELECT month_count FROM {monthly_table}
             WHERE {owner_col} = ? AND month_start >= ?), 0)"
        );
        let monthly_used: i64 = sqlx::query_scalar(&monthly_sql)
            .bind(id)
            .bind(month_start)
            .fetch_one(&mut *tx)
            .await?;

        let verdict = if account {
            TokenQuotaVerdict::new_without_hourly_enforcement(
                hourly_used,
                hourly_limit,
                daily_used.saturating_add(outstanding),
                daily_limit,
                monthly_used.saturating_add(outstanding),
                monthly_limit,
            )
        } else {
            TokenQuotaVerdict::new(
                hourly_used.saturating_add(outstanding),
                hourly_limit,
                daily_used.saturating_add(outstanding),
                daily_limit,
                monthly_used.saturating_add(outstanding),
                monthly_limit,
            )
        };
        if verdict.projected_window(credits).is_some() {
            tx.commit().await?;
            return Ok(CreditReservationOutcome::Denied(verdict));
        }

        let reservation_id = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO quota_credit_reservations
             (id, token_id, billing_subject, credits, expires_at)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&reservation_id)
        .bind(token_id)
        .bind(billing_subject)
        .bind(credits)
        .bind(now_ts.saturating_add(CREDIT_HOLD_TTL_SECS))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        let pool = self.key_store.pool.clone();
        let clock = self.backend_time.clone();
        let renewal_id = reservation_id.clone();
        let renewal = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(CREDIT_HOLD_RENEW_SECS)).await;
                let now_ts = clock.now_ts();
                match sqlx::query(
                    "UPDATE quota_credit_reservations SET expires_at = ?
                     WHERE id = ? AND auth_token_log_id IS NULL AND expires_at > ?",
                )
                .bind(now_ts.saturating_add(CREDIT_HOLD_TTL_SECS))
                .bind(&renewal_id)
                .bind(now_ts)
                .execute(&pool)
                .await
                {
                    Ok(result) if result.rows_affected() == 0 => break,
                    Ok(_) => {}
                    Err(err) => eprintln!("credit reservation renewal failed: {err}"),
                }
            }
        });
        Ok(CreditReservationOutcome::Reserved(CreditReservation {
            store: self.key_store.clone(),
            id: reservation_id,
            dispatched: false,
            renewal,
        }))
    }
}
