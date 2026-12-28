
import random
import uuid
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import dlt
from faker import Faker


fake = Faker("vi_VN")

dlt.config["load.truncate_staging_dataset"] = True

VIETNAM_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

# Dùng namespace cố định để tạo order_id ổn định
ORDER_NAMESPACE = uuid.UUID("12345678-1234-5678-1234-567812345678")


@dlt.source
def ecommerce_source(
    num_customers: int = 200,
    min_orders: int = 500,
    max_orders: int = 1500,
):

    customer_ids = [
        f"CUST-{i:04d}"
        for i in range(1, num_customers + 1)
    ]

    catalog = [
        {
            "product_id": "PROD-001",
            "product_name": "Bàn phím cơ Keychron",
            "category": "Phụ kiện",
            "unit_price": 1850000,
        },
        {
            "product_id": "PROD-002",
            "product_name": "Chuột Logitech MX Master",
            "category": "Phụ kiện",
            "unit_price": 2200000,
        },
        {
            "product_id": "PROD-003",
            "product_name": "Màn hình Dell UltraSharp 27",
            "category": "Màn hình",
            "unit_price": 8500000,
        },
        {
            "product_id": "PROD-004",
            "product_name": "Tai nghe Sony WH-1000XM5",
            "category": "Âm thanh",
            "unit_price": 6900000,
        },
        {
            "product_id": "PROD-005",
            "product_name": "Cáp sạc Anker Type-C 100W",
            "category": "Phụ kiện",
            "unit_price": 350000,
        },
        {
            "product_id": "PROD-006",
            "product_name": "Ghế công thái học Ergonomic",
            "category": "Nội thất",
            "unit_price": 4500000,
        },
    ]

    # CUSTOMERS
    @dlt.resource(
        name="customers",
        primary_key="customer_id",
        write_disposition="merge",
    )
    def customers():
        tiers = ["Standard", "Silver", "Gold", "VIP"]

        batch = []

        for cid in customer_ids:
            batch.append({
                "customer_id": cid,
                "full_name": fake.name(),
                "email": fake.unique.email(),
                "phone": fake.phone_number(),
                "city": fake.city(),
                "loyalty_tier": random.choices(
                    tiers,
                    weights=[50, 25, 15, 10],
                )[0],
                "registered_at": fake.date_time_between(
                    start_date="-2y",
                    end_date="now",
                    tzinfo=timezone.utc,
                ).isoformat(),
            })

        yield batch

    # PRODUCTS
    @dlt.resource(
        name="products",
        primary_key="product_id",
        write_disposition="merge",
    )
    def products():
        now_iso = datetime.now(timezone.utc).isoformat()

        rows = []

        for item in catalog:
            rows.append({
                **item,
                "stock_quantity": random.randint(10, 500),
                "updated_at": now_iso,
            })

        yield rows

    # ORDERS
    @dlt.resource(
        name="orders",
        primary_key="order_id",
        write_disposition="merge",
    )
    def orders():

        # Lấy ngày hiện tại theo giờ Việt Nam
        today = datetime.now(VIETNAM_TZ).date()
        date_key = today.isoformat()

        # Seed riêng theo ngày để dữ liệu ổn định khi chạy lại
        seed = int(today.strftime("%Y%m%d"))
        rng = random.Random(seed)

        # Số lượng orders ngẫu nhiên nhưng cố định trong ngày
        num_orders = rng.randint(
            min_orders,
            max_orders,
        )

        statuses = [
            "completed",
            "pending",
            "cancelled",
            "shipping",
        ]

        batch = []

        for i in range(num_orders):

            product = rng.choice(catalog)
            quantity = rng.randint(1, 3)

            # ID ổn định theo ngày và số thứ tự
            order_id = str(
                uuid.uuid5(
                    ORDER_NAMESPACE,
                    f"{date_key}-order-{i + 1}",
                )
            )

            ordered_at = datetime.now(VIETNAM_TZ).isoformat()

            batch.append({
                "order_id": order_id,
                "customer_id": rng.choice(customer_ids),
                "product_id": product["product_id"],
                "quantity": quantity,
                "total_amount": (
                    product["unit_price"] * quantity
                ),
                "status": rng.choices(
                    statuses,
                    weights=[70, 15, 5, 10],
                )[0],
                "ordered_at": ordered_at,
            })

            if len(batch) == 250:
                yield batch
                batch = []

        if batch:
            yield batch

    return [
        customers,
        products,
        orders,
    ]
