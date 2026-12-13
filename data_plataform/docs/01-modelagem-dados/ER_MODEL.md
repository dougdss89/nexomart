# Entity-relationship model (OLTP, `nexomarket_db`)

How the 31 tables of the 7 schemas relate, and with what cardinality. Built from `dbapi/api/models` on 2026-12-13.
Context, requirements and the dimensional plan are in [nexomart_requisitos.md](nexomart_requisitos.md); the anomalies injected per table are in
[CHAOS_DOCUMENTATION.md](CHAOS_DOCUMENTATION.md).

## Diagram

![NexoMart ER model](../assets/er_model.png)

Vector version for zooming: [er_model.svg](../assets/er_model.svg) (open in a browser).

How to read it:

| Mark | Meaning |
|---|---|
| Solid line | Foreign key enforced by the database |
| Dashed line | Relation enforced only by the seeders (no FK constraint, see below) |
| Dotted orange line | Relation held inside a JSONB column |
| Bar at the parent end | Exactly one parent (bar and circle: optional parent, 0..1) |
| Crow's foot at the child end | Many children (circle: zero or more; bar: one or more) |
| `PK` / `FK` / `lk` | Primary key / database FK / logical key without a constraint |
| `partition: x` | Table is partitioned by `x`; `x` is part of the primary key |

Layout: schemas that reference each other are neighbours. Top row `humanresources`, `person`, `sales`; middle row `purchasing`, `product`, `warehouse`;
`marketing` sits alone at the bottom because nothing outside it points at it. `product` is in the centre because it is the hub. Lines that run sideways start on the
exact FK row, so you can see which column carries the relation; vertical ones connect table to table. Positions are set by hand in `CELLS` inside the script.

Only key columns are drawn. Full column lists are in the models and in the YAML contracts (`nexomart_contract/`).

## Relationships and cardinality

Generated from `docs/assets/er_diagram.py`; edit that file and re-run it, do not edit the table by hand.
Cardinality reads "parent : child", for example `1 : 0..N` is one parent with zero or more children.
Total: 44 relations, 35 enforced by a database FK and 9 only by the seeders, plus 1 many-to-many inside JSONB.

<!-- er:begin -->
| Parent (one side) | Child (many side) | Via column | Cardinality | Enforced by | Note |
|---|---|---|---|---|---|
| `person.countryregion` | `person.stateprovince` | `country_id` | 1 : 0..N | database FK |  |
| `person.countryregion` | `person.customer` | `country_id` | 1 : 0..N | database FK | also the partition key and part of the PK |
| `person.stateprovince` | `person.customer` | `state_province_id` | 1 : 0..N | database FK |  |
| `person.countryregion` | `person.seller` | `country_id` | 1 : 0..N | database FK |  |
| `person.customer` | `person.customer_email` | `customer_id` | 1 : 1..N | seeder only | a customer can register several emails; each one is a row, so past emails stay as history |
| `humanresources.department` | `humanresources.department` | `parent_department_id` | 0..1 : 0..N | database FK | department tree; top level has no parent |
| `humanresources.department` | `humanresources.employee` | `department_id` | 1 : 0..N | database FK |  |
| `humanresources.jobrole` | `humanresources.employee` | `jobrole_id` | 1 : 0..N | database FK |  |
| `humanresources.employee` | `humanresources.employee` | `manager_id` | 0..1 : 0..N | database FK | org pyramid; the CEO has no manager |
| `humanresources.employee` | `humanresources.department` | `manager_id` | 0..1 : 0..N | database FK | who heads the department |
| `person.countryregion` | `humanresources.employee` | `country_id` | 1 : 0..N | database FK |  |
| `person.stateprovince` | `humanresources.employee` | `state_province_id` | 0..1 : 0..N | database FK | null when the country has no states loaded |
| `product.productmodel` | `product.product` | `model_id` | 1 : 0..N | database FK |  |
| `product.productcategory` | `product.product` | `category_id` | 1 : 0..N | database FK |  |
| `product.productcategory` | `product.productcategory` | `parent_category_id` | 0..1 : 0..N | database FK | category tree |
| `product.product` | `product.productembedding` | `product_id` | 1 : 0..1 | seeder only | unique column; FK left out on purpose |
| `sales.saleschannel` | `sales.salesorder` | `saleschannel_id` | 1 : 0..N | database FK |  |
| `sales.specialoffer` | `sales.salesorder` | `specialoffer_id` | 1 : 0..N | database FK |  |
| `person.seller` | `sales.salesorder` | `store_id` | 1 : 0..N | database FK | the selling store is a seller |
| `person.customer` | `sales.salesorder` | `customer_id` | 1 : 0..N | seeder only | customer and salesorder are both partitioned |
| `sales.specialoffer` | `sales.specialofferproduct` | `special_offer_id` | 1 : 0..N | database FK | bridge: offers to products |
| `product.product` | `sales.specialofferproduct` | `product_id` | 1 : 0..N | database FK | bridge: offers to products |
| `sales.salesorder` | `sales.ordereventlog` | `salesorder_id` | 1 : 1..N | seeder only | about 4.8 events per order |
| `sales.salesorder` | `sales.returnorder` | `salesordernumber` | 1 : 0..N | seeder only | joins on the order number (SO-...), not the id |
| `person.customer` | `sales.returnorder` | `customer_id` | 1 : 0..N | seeder only |  |
| `person.seller` | `sales.returnorder` | `store_id` | 1 : 0..N | database FK |  |
| `product.product` | `sales.returnorder` | `product_id` | 1 : 0..N | database FK |  |
| `warehouse.warehouselocation` | `warehouse.productinventory` | `warehouselocation_id` | 1 : 0..N | database FK |  |
| `product.product` | `warehouse.productinventory` | `product_id` | 1 : 0..N | database FK |  |
| `warehouse.transactiontype` | `warehouse.transactionhistory` | `transactiontype_id` | 1 : 0..N | database FK |  |
| `product.product` | `warehouse.transactionhistory` | `product_id` | 1 : 0..N | database FK |  |
| `sales.salesorder` | `warehouse.transactionhistory` | `reference_order_id` | 1 : 0..N | seeder only | stock movement caused by an order; line id is a second, nullable column |
| `purchasing.vendor` | `purchasing.purchaseorderheader` | `vendor_id` | 1 : 0..N | database FK |  |
| `humanresources.employee` | `purchasing.purchaseorderheader` | `employee_id` | 1 : 0..N | database FK | buyer who raised the order |
| `purchasing.purchaseorderheader` | `purchasing.purchaseorderdetail` | `purchaseorderheader_id` | 1 : 1..N | seeder only | 1 to 4 lines per header (fan-out seeder) |
| `product.product` | `purchasing.purchaseorderdetail` | `product_id` | 1 : 0..N | database FK |  |
| `purchasing.purchaseorderheader` | `purchasing.purchaseorderaudit` | `purchaseorderheader_id` | 1 : 0..N | seeder only | audit trail created after the header (fan-out seeder) |
| `humanresources.employee` | `purchasing.purchaseorderaudit` | `employee_id` | 1 : 0..N | database FK | who changed the order |
| `marketing.channel` | `marketing.marketingcampaign` | `channel_id` | 1 : 0..N | database FK | not linked to sales.saleschannel |
| `marketing.marketingcampaign` | `marketing.marketingadgroup` | `campaign_id` | 1 : 0..N | database FK |  |
| `marketing.marketingadgroup` | `marketing.advertise` | `ad_group_id` | 1 : 0..N | database FK |  |
| `marketing.marketingcampaign` | `marketing.dailyperformance` | `campaign_id` | 1 : 0..N | database FK | fact grain: ad x day |
| `marketing.marketingadgroup` | `marketing.dailyperformance` | `ad_group_id` | 1 : 0..N | database FK |  |
| `marketing.advertise` | `marketing.dailyperformance` | `ad_id` | 1 : 0..N | database FK |  |
| `sales.salesorder` | `product.product` | `order_items (JSONB)` | 0..N : 0..N | JSONB | each order item carries a product_id; unnested to fact_sales_order_item in the lakehouse |
<!-- er:end -->

## What the model shows

1. **`product.product` is the hub.** It is referenced by 6 tables across 4 schemas (offers, returns, inventory, stock movements, purchase lines, embeddings),
   plus sales orders through the JSONB items. A product change reaches almost every domain.
2. **Four paths carry the business.**
   - Selling: `customer` to `salesorder` to `ordereventlog`, with `returnorder` and `transactionhistory` hanging off the order.
   - Buying: `vendor` and `employee` to `purchaseorderheader` to `purchaseorderdetail` and `purchaseorderaudit`.
   - Stock: `warehouselocation` and `product` to `productinventory`; every movement in `transactionhistory` has a type, a product and an order.
   - Marketing: `channel` to `marketingcampaign` to `marketingadgroup` to `advertise`, all landing in `dailyperformance` (grain: ad x day).
3. **Geography is shared.** `person.countryregion` and `person.stateprovince` feed customers, sellers and employees. `state_province_id` is optional for
   employees (a country can have no states loaded).
4. **Two self-referencing trees and one org pyramid.** Product categories and departments are trees (`parent_*_id`); employees form a pyramid through
   `manager_id`, and a department also points to its manager, so department and employee reference each other.

## Why some relations have no foreign key

On 2026-08-13 the big tables were partitioned (migrations `001` to `005` in `configs/postgresql/migrations`, plus range partitions on purchase order detail and audit).
Postgres needs the partition key inside every primary key, so `customer` is keyed by `(customer_id, country_id)`, `salesorder` by `(salesorder_id, order_date)`, and so on. A child table would have to carry
that second column to reference the parent, and it does not, so those FKs were dropped and the seeders enforce them instead
(they always read the real parent ids from the database before inserting).

Consequences worth knowing:

- Dashed lines are real relations, but the database will not stop an orphan. The chaos catalogue injects some on purpose (for example orders pointing at a
  product that no longer exists).
- Any join across a dashed line is a candidate for an orphan check in Silver (`LEFT JOIN ... WHERE parent IS NULL`).
- `returnorder` joins to its order through the order number (`SO-...`), not the numeric id.

## Gaps in the model (not bugs, but be aware)

| Gap | Effect |
|---|---|
| `marketing.channel` and `sales.saleschannel` are unrelated tables | The bus matrix wants one conformed `channel` dimension; Gold has to build the mapping |
| `purchasing.vendor.business_entity_id` points at nothing | Vendors have no person or company master to join to |
| No employee link on sales | No salesperson per order in the OLTP; `store_id` is a seller, not an employee |
| `product.productembedding.product_id` is unique but has no FK | Can drift if a product is deleted |
| Orders store items as JSONB, not as rows | There is no `order_item` table; Gold unnests the JSONB to get one row per item |

## Regenerate

```bash
python3 docs/assets/er_diagram.py
```

Needs Graphviz (`neato`) on the PATH. It rewrites `er_model.png`, `er_model.svg`, `er_model.dot` and the table above. Run it whenever a model gains or loses a foreign key.
