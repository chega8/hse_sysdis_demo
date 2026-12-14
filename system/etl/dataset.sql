CREATE TEMP TABLE eligible AS
WITH baskets AS (
    SELECT order_id, min(seller_id) AS seller_id, count(*)::int AS item_count,
           sum(price::decimal(18,2)) AS items_value_brl, sum(freight_value::decimal(18,2)) AS freight_value_brl
    FROM order_items
    GROUP BY order_id
    HAVING count(DISTINCT seller_id) = 1 AND count(seller_id) = count(*)
       AND count(price) = count(*) AND count(freight_value) = count(*)
)
SELECT o.order_id, b.seller_id, o.order_purchase_timestamp::timestamp AS purchased_at,
       o.order_delivered_customer_date::timestamp AS label_at,
       o.order_estimated_delivery_date::date - o.order_purchase_timestamp::date AS promised_days,
       (s.seller_state = c.customer_state)::int AS same_state,
       b.item_count, b.items_value_brl, b.freight_value_brl,
       (o.order_delivered_customer_date::date > o.order_estimated_delivery_date::date)::int AS late
FROM orders o JOIN baskets b USING (order_id)
JOIN sellers s USING (seller_id) JOIN customers c USING (customer_id)
WHERE o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL
  AND o.order_estimated_delivery_date IS NOT NULL AND o.order_purchase_timestamp IS NOT NULL
  AND s.seller_state IS NOT NULL AND c.customer_state IS NOT NULL;

-- Each delivery contributes to history from the following morning.
CREATE TEMP TABLE seller_history AS
SELECT seller_id, label_at::date + 1 AS valid_from,
       sum(count(*)) OVER history AS delivered_count, sum(sum(late)) OVER history AS late_count
FROM eligible GROUP BY seller_id, label_at::date
WINDOW history AS (PARTITION BY seller_id ORDER BY label_at::date);

CREATE TEMP TABLE sampled AS
WITH periods AS (
    SELECT *, CASE
        WHEN purchased_at < date '2018-03-01' THEN 'train'
        WHEN purchased_at < date '2018-05-01' THEN 'tune'
        ELSE 'test' END AS split
    FROM eligible
    WHERE (purchased_at < date '2018-03-01' AND label_at < date '2018-03-01')
       OR (purchased_at >= date '2018-03-01' AND purchased_at < date '2018-05-01'
           AND label_at < date '2018-05-01')
       OR purchased_at >= date '2018-05-01'
), ranked AS (
    SELECT *, CASE WHEN split = 'train' THEN 8000 ELSE 1000 END AS quota,
           count(*) OVER (PARTITION BY split, late) AS population,
           row_number() OVER (PARTITION BY split ORDER BY sha256('delivery-v1:' || order_id), order_id) AS ranking
    FROM periods
)

SELECT r.order_id, r.seller_id, r.purchased_at, r.purchased_at::date AS history_date, r.label_at, r.late,
       'delivery-v1' AS feature_version, r.split, r.population,
       r.promised_days, r.same_state, r.item_count, r.items_value_brl, r.freight_value_brl,
       coalesce(h.delivered_count, 0)::int AS seller_delivered_count,
       coalesce(h.late_count::double / h.delivered_count, 0) AS seller_late_rate,
       coalesce(h.late_count, 0)::int AS seller_late_count
FROM (SELECT * FROM ranked WHERE ranking <= quota) r
ASOF LEFT JOIN seller_history h
ON r.seller_id = h.seller_id AND r.purchased_at::date >= h.valid_from;
