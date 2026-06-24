import csv
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query


app = FastAPI(title="Internal Product Catalog API")


def _products():
    with Path("products.csv").open(encoding="utf-8", newline="") as file:
        return [
            {
                "code": row["code"].replace(" ", "").upper(),
                "name_normalized": row["name_normalized"],
                "category": row["category"],
                "supplier_origin_country": row["supplier_origin_country"],
                "status": row["status"],
            }
            for row in csv.DictReader(file)
        ]


@app.get("/products")
def list_products(page: int = Query(1, ge=1), page_size: int = Query(100, ge=1, le=500)):
    products = _products()
    start = (page - 1) * page_size
    end = start + page_size
    return {"page": page, "page_size": page_size, "total": len(products), "items": products[start:end]}


@app.get("/products/{code}")
def get_product(code: str):
    normalized_code = code.replace(" ", "").upper()
    for product in _products():
        if product["code"] == normalized_code:
            return product
    raise HTTPException(status_code=404, detail="Product not found")
