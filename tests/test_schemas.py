from bank_delta_pipeline.schemas import transactions_schema, customers_schema


def test_transactions_schema_has_required_fields():
    fields = {field.name for field in transactions_schema.fields}
    assert "transaction_id" in fields
    assert "customer_id" in fields
    assert "amount" in fields


def test_customers_schema_has_required_fields():
    fields = {field.name for field in customers_schema.fields}
    assert "customer_id" in fields
    assert "region" in fields
