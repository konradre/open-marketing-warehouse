-- Stripe marts (DESIGN.md §4, T5): revenue by date and by campaign key where attribution metadata exists.
-- Amounts are Stripe minor units in raw. The views convert to currency amounts with one divisor, the same in every
-- view: 1 for the zero-decimal currencies (JPY, KRW, ...), which are already whole units; 1000 for the three-decimal
-- ones (BHD, JOD, KWD, OMR, TND); 100 for the rest. UGX and ISK have no decimals in practice, but Stripe still
-- represents them with two (500 is 5 UGX), so they are divided by 100. Applied by omw.pipelines.stripe after each load.

CREATE OR REPLACE VIEW marts.stripe_revenue (
    source LowCardinality(String) COMMENT 'Always stripe',
    report LowCardinality(String) COMMENT 'Report grain, always invoices: one row per paid invoice. Sum amount for revenue',
    date Date COMMENT 'Day the invoice was paid (UTC). Invoices can later be refunded or voided: refunds are not netted here',
    invoice_id String COMMENT 'Stripe invoice id',
    customer_id String COMMENT 'Stripe customer id',
    subscription_id String COMMENT 'Stripe subscription id, empty for one-off invoices',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency of the invoice, upper case (Stripe reports lower case)',
    amount Decimal(18, 2) COMMENT 'Amount paid in the invoice currency (minor units / 100, whole units for zero-decimal currencies, minor units / 1000 for three-decimal ones)',
    amount_minor Int64 COMMENT 'Amount paid in Stripe minor units, as reported',
    billing_reason LowCardinality(String) COMMENT 'subscription_create, subscription_cycle, subscription_update, manual, ...',
    campaign_key String COMMENT 'Campaign key for cross-source joins (DESIGN.md §6): metadata.campaign_key on the invoice, else the subscription, else the customer. Empty when no attribution metadata exists',
    utm_source String COMMENT 'utm_source from metadata, invoice first then subscription then customer. Empty when absent',
    utm_medium String COMMENT 'utm_medium from metadata, same precedence',
    utm_campaign String COMMENT 'utm_campaign from metadata, same precedence',
    attributed Bool COMMENT 'True when any attribution metadata exists for the invoice. Unattributed revenue is real revenue: never drop it when comparing to spend'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT 'stripe' AS source, 'invoices' AS report, toDate(i.paid_at) AS date, i.id AS invoice_id,
       i.customer_id AS customer_id, i.subscription_id AS subscription_id, upper(i.currency) AS currency,
       toDecimal64(i.amount_paid, 2) / multiIf(i.currency IN ('bif','clp','djf','gnf','jpy','kmf','krw','mga','pyg','rwf','vnd','vuv','xaf','xof','xpf'), 1, i.currency IN ('bhd','jod','kwd','omr','tnd'), 1000, 100) AS amount,
       i.amount_paid AS amount_minor, i.billing_reason AS billing_reason,
       multiIf(i.campaign_key != '', i.campaign_key, s.campaign_key != '', s.campaign_key, c.campaign_key) AS campaign_key,
       multiIf(i.utm_source != '', i.utm_source, s.utm_source != '', s.utm_source, c.utm_source) AS utm_source,
       multiIf(i.utm_medium != '', i.utm_medium, s.utm_medium != '', s.utm_medium, c.utm_medium) AS utm_medium,
       multiIf(i.utm_campaign != '', i.utm_campaign, s.utm_campaign != '', s.utm_campaign, c.utm_campaign) AS utm_campaign,
       (campaign_key != '' OR utm_source != '' OR utm_medium != '' OR utm_campaign != '') AS attributed
FROM raw.stripe___invoices AS i
LEFT JOIN raw.stripe___subscriptions AS s ON s.id = i.subscription_id
LEFT JOIN raw.stripe___customers AS c ON c.id = i.customer_id
WHERE i.status = 'paid' AND i.amount_paid > 0;

CREATE OR REPLACE VIEW marts.stripe_revenue_daily (
    source LowCardinality(String) COMMENT 'Always stripe',
    report LowCardinality(String) COMMENT 'Report grain, always revenue_daily: one row per day, currency and campaign key. Sums to stripe_revenue',
    date Date COMMENT 'Day the invoices were paid (UTC)',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency, upper case. Never sum across currencies',
    campaign_key String COMMENT 'Campaign key for cross-source joins, empty for unattributed revenue',
    utm_source String COMMENT 'utm_source of the attribution, empty when absent',
    utm_medium String COMMENT 'utm_medium of the attribution, empty when absent',
    utm_campaign String COMMENT 'utm_campaign of the attribution, empty when absent',
    revenue Decimal(18, 2) COMMENT 'Sum of paid invoice amounts in the currency',
    invoices UInt64 COMMENT 'Paid invoices',
    customers UInt64 COMMENT 'Distinct paying customers. Not additive across days'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT source, 'revenue_daily' AS report, date, currency, campaign_key, utm_source, utm_medium, utm_campaign,
       sum(amount) AS revenue, count() AS invoices, uniqExact(customer_id) AS customers
FROM marts.stripe_revenue
GROUP BY source, date, currency, campaign_key, utm_source, utm_medium, utm_campaign;

CREATE OR REPLACE VIEW marts.stripe_subscriptions (
    source LowCardinality(String) COMMENT 'Always stripe',
    subscription_id String COMMENT 'Stripe subscription id',
    customer_id String COMMENT 'Stripe customer id',
    status LowCardinality(String) COMMENT 'active, trialing, past_due, canceled, unpaid, incomplete, incomplete_expired, paused, as of the last sync. A subscription scheduled to cancel stays active until the cancellation takes effect',
    created DateTime COMMENT 'When the subscription was created (UTC)',
    canceled_at DateTime COMMENT 'When the cancellation was requested (UTC), 1970-01-01 when never canceled. Also set on an active subscription whose cancellation is scheduled for later: filter status, not canceled_at, for the live ones',
    cancel_at DateTime COMMENT 'When a scheduled cancellation takes effect (UTC), 1970-01-01 when none is scheduled',
    cancel_at_period_end Bool COMMENT 'true when the subscription will cancel (if active) or did cancel (if canceled) at the end of its billing period',
    ended_at DateTime COMMENT 'When the subscription ended (UTC), 1970-01-01 while it has not ended',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency, upper case',
    interval LowCardinality(String) COMMENT 'Billing interval of the first item: month, year, week, day',
    unit_amount Decimal(18, 2) COMMENT 'Price of the first item per interval in the currency',
    quantity UInt64 COMMENT 'Quantity of the first item',
    product_id String COMMENT 'Stripe product id of the first item',
    campaign_key String COMMENT 'Campaign key from the subscription metadata, else the customer metadata. Empty when absent',
    utm_source String COMMENT 'utm_source from the subscription metadata, else the customer. Empty when absent',
    utm_medium String COMMENT 'utm_medium, same precedence',
    utm_campaign String COMMENT 'utm_campaign, same precedence'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT s.source AS source, s.id AS subscription_id, s.customer_id AS customer_id, s.status AS status, s.created AS created,
       s.canceled_at AS canceled_at, s.cancel_at AS cancel_at, s.cancel_at_period_end AS cancel_at_period_end,
       s.ended_at AS ended_at, upper(s.currency) AS currency, s.interval AS interval,
       toDecimal64(s.unit_amount, 2) / multiIf(s.currency IN ('bif','clp','djf','gnf','jpy','kmf','krw','mga','pyg','rwf','vnd','vuv','xaf','xof','xpf'), 1, s.currency IN ('bhd','jod','kwd','omr','tnd'), 1000, 100) AS unit_amount, toUInt64(s.quantity) AS quantity, s.product_id AS product_id,
       if(s.campaign_key != '', s.campaign_key, c.campaign_key) AS campaign_key,
       if(s.utm_source != '', s.utm_source, c.utm_source) AS utm_source,
       if(s.utm_medium != '', s.utm_medium, c.utm_medium) AS utm_medium,
       if(s.utm_campaign != '', s.utm_campaign, c.utm_campaign) AS utm_campaign
FROM raw.stripe___subscriptions AS s
LEFT JOIN raw.stripe___customers AS c ON c.id = s.customer_id;

CREATE OR REPLACE VIEW marts.stripe_balance (
    source LowCardinality(String) COMMENT 'Always stripe',
    report LowCardinality(String) COMMENT 'Report grain, always balance: one row per balance transaction (charges, refunds, disputes, payouts, fees). Filter on reporting_category before summing',
    date Date COMMENT 'Day the transaction was created (UTC). Refunds are dated when refunded, not when the original charge was paid',
    transaction_id String COMMENT 'Stripe balance transaction id',
    type LowCardinality(String) COMMENT 'Stripe transaction type: charge, payment, refund, payment_refund, payout, adjustment, stripe_fee, ...',
    reporting_category LowCardinality(String) COMMENT 'Stripe reporting category: charge, refund, dispute, dispute_reversal, payout, fee, adjustment, ...',
    status LowCardinality(String) COMMENT 'available or pending, as of now: a transaction loaded while pending counts as available once available_on has passed',
    currency LowCardinality(String) COMMENT 'ISO 4217 currency of the transaction, upper case',
    gross Decimal(18, 2) COMMENT 'Gross amount in the currency: positive for charges, negative for refunds and payouts',
    fee Decimal(18, 2) COMMENT 'Stripe fees taken on the transaction, in the currency (negative on a refund when fees are returned)',
    net Decimal(18, 2) COMMENT 'gross minus fee: what moved the Stripe balance',
    source_id String COMMENT 'The charge, refund, payout or dispute the transaction belongs to',
    available_on DateTime COMMENT 'When the funds become available for payout (UTC)'
) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
SELECT source, 'balance' AS report, toDate(created_at) AS date, id AS transaction_id, type, reporting_category,
       -- Balance transactions are loaded once, when created, and Stripe moves them from pending to available later.
       -- available_on is known from the start, so the status is derived here instead of trusting the loaded one.
       if(status = 'pending' AND available_on <= now(), 'available', status) AS status,
       -- b.currency is the loaded column, lower case as Stripe reports it. A bare `currency` here is the upper-case
       -- alias of this SELECT, which matches none of the lists below.
       upper(b.currency) AS currency,
       toDecimal64(amount, 2) / multiIf(b.currency IN ('bif','clp','djf','gnf','jpy','kmf','krw','mga','pyg','rwf','vnd','vuv','xaf','xof','xpf'), 1, b.currency IN ('bhd','jod','kwd','omr','tnd'), 1000, 100) AS gross,
       toDecimal64(fee, 2) / multiIf(b.currency IN ('bif','clp','djf','gnf','jpy','kmf','krw','mga','pyg','rwf','vnd','vuv','xaf','xof','xpf'), 1, b.currency IN ('bhd','jod','kwd','omr','tnd'), 1000, 100) AS fee,
       toDecimal64(net, 2) / multiIf(b.currency IN ('bif','clp','djf','gnf','jpy','kmf','krw','mga','pyg','rwf','vnd','vuv','xaf','xof','xpf'), 1, b.currency IN ('bhd','jod','kwd','omr','tnd'), 1000, 100) AS net,
       source_id, available_on
FROM raw.stripe___balance_transactions AS b;
