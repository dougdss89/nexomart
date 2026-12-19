# ruff: noqa: E402
"""
Setup script: creates schemas and all tables in nexomarket_db.
Usage: uv run python dbapi/create_tables.py

From the Airflow worker (no dbapi container needed), narrow PYTHONPATH like the DAGs do, because the
worker's default one has /dockervol/configs, whose own `api` package hides dbapi/api:
  docker exec -w /dockervol airflow_worker bash -c \
    "PYTHONPATH=/dockervol:/dockervol/dbapi uv run --project /dockervol python dbapi/create_tables.py"

create_all builds plain tables only: the partitioned ones (see configs/postgresql/migrations/) must be
re-created by those migrations afterwards. Never run it against a database that already has data.
"""

import asyncio
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dbapi"))

from api.config.base import Base

# Import every model so it registers itself in Base.metadata (create_all only creates registered tables)
from api.models.humanresources.department import HumanResourcesDepartmentModel  # noqa: F401
from api.models.humanresources.employee import HumanResourcesEmployeeModel  # noqa: F401
from api.models.humanresources.jobrole import HumanResourcesJobRoleModel  # noqa: F401
from api.models.marketing.marketing_adgroup import MarketingAdGroupModel  # noqa: F401
from api.models.marketing.marketing_advertise import MarketingAdvertiseModel  # noqa: F401
from api.models.marketing.marketing_campaign import MarketingCampaignModel  # noqa: F401
from api.models.marketing.marketing_channel import MarketingChannelModel  # noqa: F401
from api.models.marketing.marketing_dailyperformance import (
    MarketingDailyPerformanceModel,  # noqa: F401
)
from api.models.person.country_region import CountryRegionModel  # noqa: F401
from api.models.person.customer import CustomerModel  # noqa: F401
from api.models.person.customer_email import CustomerEmailModel  # noqa: F401
from api.models.person.seller import SellerModel  # noqa: F401
from api.models.person.state_province import StateProvinceModel  # noqa: F401
from api.models.product.product import Product  # noqa: F401
from api.models.product.product_embedding import ProductEmbeddingModel  # noqa: F401
from api.models.product.productcategory import ProductCategoryModel  # noqa: F401
from api.models.product.productmodel import ProductModel  # noqa: F401
from api.models.purchasing.purchaseorderaudit import PurchaseOrderAuditModel  # noqa: F401
from api.models.purchasing.purchaseorderdetail import PurchaseOrderDetailModel  # noqa: F401
from api.models.purchasing.purchaseorderheader import PurchaseOrderHeaderModel  # noqa: F401
from api.models.purchasing.vendor import PurchaseVendorModel  # noqa: F401
from api.models.sales.ordereventlog import SalesOrderEventLogModel  # noqa: F401
from api.models.sales.returnorder import SalesReturnOrderModel  # noqa: F401
from api.models.sales.saleschannel import SalesChannelModel  # noqa: F401
from api.models.sales.salesorder import SalesOrderModel  # noqa: F401
from api.models.sales.specialoffer import SpecialOfferModel  # noqa: F401
from api.models.sales.specialofferproduct import SpecialOfferProductModel  # noqa: F401
from api.models.warehouse.productinventory import WarehouseProductInventoryModel  # noqa: F401
from api.models.warehouse.transactionhistory import TransactionHistoryModel  # noqa: F401
from api.models.warehouse.transactiontype import WarehouseTransactionType  # noqa: F401
from api.models.warehouse.warehouselocation import WarehouseLocationModel  # noqa: F401
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from configs.api.settings import settings

DATABASE_URL = settings.DATABASE_URL

SCHEMAS = ["product", "person", "sales", "warehouse", "humanresources", "marketing", "purchasing"]


async def setup():
    engine = create_async_engine(DATABASE_URL, echo=False)

    async with engine.begin() as conn:
        # 1. Create schemas
        for schema in SCHEMAS:
            await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        print(f"✅ {len(SCHEMAS)} schemas created")

        # 2. Create extensions
        await conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        print("✅ Extensions: uuid-ossp, vector")

        # 3. Create all tables
        await conn.run_sync(Base.metadata.create_all)
        print("✅ Tables created")

    # 4. Count created tables
    async with engine.connect() as conn:
        result = await conn.execute(
            text("""
            SELECT schemaname, COUNT(*) as n
            FROM pg_tables
            WHERE schemaname = ANY(:schemas)
            GROUP BY schemaname
            ORDER BY schemaname
        """),
            {"schemas": SCHEMAS},
        )
        rows = result.fetchall()
        total = sum(r.n for r in rows)
        for r in rows:
            print(f"   {r.schemaname}: {r.n} tables")
        print(f"\n✅ Total: {total} tables across {len(rows)} schemas")

    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(setup())
