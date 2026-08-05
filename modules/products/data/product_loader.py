import asyncio
import csv
import time
import uuid
from pathlib import Path

import numpy as np

from app.config import settings
from app.db.redis_client import get_redis_client
from app.modules.ai.helpers.embeddings import generate_embeddings


INDEX_NAME = "idx:products"


async def create_product_index(drop_existing: bool = False):
    client = await get_redis_client()

    try:
        if drop_existing:
            try:
                await client.execute_command(
                    "FT.DROPINDEX",
                    INDEX_NAME,
                )
                print("✅ Dropped existing product index")
            except Exception as e:
                if "Unknown Index name" in str(e):
                    print("ℹ️ No existing index to drop")
                else:
                    print(f"⚠️ Error dropping index: {e}")

        await client.execute_command(
            "FT.CREATE",
            INDEX_NAME,
            "ON",
            "JSON",
            "PREFIX",
            1,
            "products:",
            "SCHEMA",
            "$.name",
            "AS",
            "name",
            "TEXT",
            "SORTABLE",
            "$.description",
            "AS",
            "description",
            "TEXT",
            "$.category",
            "AS",
            "category",
            "TAG",
            "$.brand",
            "AS",
            "brand",
            "TAG",
            "$.salePrice",
            "AS",
            "salePrice",
            "NUMERIC",
            "$.marketPrice",
            "AS",
            "marketPrice",
            "NUMERIC",
            "$.rating",
            "AS",
            "rating",
            "NUMERIC",
            "$.productInfoEmbeddings",
            "AS",
            "embedding",
            "VECTOR",
            "HNSW",
            8,
            "TYPE",
            "FLOAT32",
            "DIM",
            1024,
            "DISTANCE_METRIC",
            "L2",
        )

        print("✅ Search index created")

    except Exception as e:
        if "Index already exists" in str(e):
            print("📋 Index already exists")
        else:
            raise


async def load_products_from_csv(
    csv_file_path: str,
    batch_size: int = 50,
    max_products: int = 1000,
    drop_existing: bool = False,
):
    client = await get_redis_client()

    print("🔄 Initializing Redis...")

    if drop_existing:
        print("🗑 Dropping existing products...")

        keys = await client.keys("products:*")

        if keys:
            await client.delete(*keys)
            print(f"Deleted {len(keys)} products")

    await create_product_index(drop_existing)

    print(f"📂 Reading {csv_file_path}")

    excluded_categories = {
        "Beauty & Hygiene",
        "Cleaning & Household",
        "Baby Care",
    }

    products = []

    with open(csv_file_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            if len(products) >= max_products:
                break

            if not row.get("product", "").strip():
                continue

            category = row.get("category", "").strip()

            if category in excluded_categories:
                continue

            sale_price = float(row.get("sale_price") or 0)
            market_price = float(row.get("market_price") or 0)

            discount = (
                round(((market_price - sale_price) / market_price) * 100)
                if market_price > 0
                else 0
            )

            products.append(
                {
                    "id": row.get("index") or str(uuid.uuid4()),
                    "name": row.get("product", "").strip(),
                    "category": category or "Uncategorized",
                    "subCategory": row.get("sub_category", "").strip(),
                    "brand": row.get("brand", "").strip(),
                    "salePrice": sale_price,
                    "marketPrice": market_price,
                    "type": row.get("type", "").strip(),
                    "rating": float(row.get("rating") or 0),
                    "description": row.get("description", "").strip(),
                    "discount": discount,
                    "isOnSale": market_price > sale_price,
                }
            )

    print(f"✅ Processing {len(products)} products")

    categories = set()
    brands = set()
    total_processed = 0

    for i in range(0, len(products), batch_size):

        batch = products[i : i + batch_size]

        print(
            f"Batch {(i//batch_size)+1}/{(len(products)+batch_size-1)//batch_size}"
        )

        texts = [
            f"{p['name']} {p['brand']} {p['type']} {p['description'][:200]}"
            for p in batch
        ]

        embeddings = await generate_embeddings(texts)

        pipe = client.pipeline(transaction=False)

        for product, embedding in zip(batch, embeddings):

            product["productInfoEmbeddings"] = np.asarray(
                embedding,
                dtype=np.float32,
            ).tobytes()

            await pipe.json().set(
                f"products:{product['id']}",
                "$",
                product,
            )

            categories.add(product["category"])
            brands.add(product["brand"])

        try:
            await pipe.execute()

            total_processed += len(batch)

            print(f"✅ Total processed: {total_processed}")

            await asyncio.sleep(0.1)

        except Exception as e:
            print(e)
            continue

    return {
        "success": True,
        "products_loaded": total_processed,
        "categories": len(categories),
        "brands": len(brands),
    }


async def check_redis_memory():
    client = await get_redis_client()

    try:
        info = await client.info("memory")

        print("🧠 Redis Memory")
        print(f"Used: {info.get('used_memory_human')}")
        print(f"Max : {info.get('maxmemory_human')}")

        return info

    except Exception as e:
        print(e)
        return None