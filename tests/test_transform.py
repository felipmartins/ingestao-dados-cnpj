from stefania_pipeline.transform import transform_record


def test_transform_normalizes_keys_and_blank_values() -> None:
    record = {" Nome Completo ": "  Stefania  ", "Observacao": "  ", "Idade": 30}

    assert transform_record(record) == {
        "nome_completo": "Stefania",
        "observacao": None,
        "idade": 30,
    }


def test_transform_handles_nested_values() -> None:
    record = {"Endereco": {"Código Postal": " 01000-000 "}, "Tags": [" A ", ""]}

    assert transform_record(record) == {
        "endereco": {"codigo_postal": "01000-000"},
        "tags": ["A", None],
    }
