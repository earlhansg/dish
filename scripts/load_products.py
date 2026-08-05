from pathlib import Path
import argparse
import asyncio
import sys

from app.modules.products.data.product_loader import (
    load_products_from_csv,
    check_redis_memory,
)


async def main():
    try:
        print("🚀 Starting optimized product loading process...")

        # Check Redis memory first
        await check_redis_memory()

        parser = argparse.ArgumentParser(
            description="Load products from a CSV file into the database."
        )

        parser.add_argument(
            "csv_file",
            nargs="?",
            default=str(
                Path(__file__).resolve().parent.parent
                / "app"
                / "modules"
                / "products"
                / "data"
                / "bigbasket-products.csv"
            ),
            help="Path to the CSV file.",
        )

        parser.add_argument(
            "batch_size",
            nargs="?",
            type=int,
            default=100,
            help="Number of products to process per batch.",
        )

        parser.add_argument(
            "max_products",
            nargs="?",
            type=int,
            default=2000,
            help="Maximum number of products to import.",
        )

        parser.add_argument(
            "--drop",
            "--fresh",
            action="store_true",
            dest="drop_existing",
            help="Drop existing product data before importing.",
        )

        args = parser.parse_args()

        print(f"📂 Loading from: {args.csv_file}")
        print(f"⚙️  Batch size: {args.batch_size}, Max products: {args.max_products}")
        print(f"🗑️  Drop existing: {'YES' if args.drop_existing else 'NO'}")

        if args.drop_existing:
            print(
                "⚠️  WARNING: This will delete all existing product data and recreate the index!"
            )

        result = await load_products_from_csv(
            csv_file_path=args.csv_file,
            batch_size=args.batch_size,
            max_products=args.max_products,
            drop_existing=args.drop_existing,
        )

        print("✅ Product loading completed successfully!")
        print(
            f"📊 Summary: "
            f"{result['products_loaded']} products, "
            f"{result['categories']} categories, "
            f"{result['brands']} brands"
        )

        sys.exit(0)

    except Exception as e:
        print(f"❌ Failed to load products: {e}")

        print("\n💡 Usage:")
        print("   uv run python scripts/load_products.py [csvFile] [batchSize] [maxProducts] [--drop]")
        print("   uv run python scripts/load_products.py --drop")
        print("   uv run python scripts/load_products.py products.csv 50 1000")
        print("   uv run python scripts/load_products.py --drop products.csv")

        print("\n💡 Troubleshooting:")
        print("1. Increase Redis memory limit")
        print("2. Reduce batch size")
        print("3. Use Redis with more memory or Redis Cloud")
        print("4. Use --drop to recreate the index")

        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())