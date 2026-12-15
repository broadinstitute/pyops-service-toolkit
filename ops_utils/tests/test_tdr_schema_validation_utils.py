import pytest

from ops_utils.tdr_utils.tdr_schema_validation_utils import (
    TDRSchemaValidationError,
    ValidateRowsAgainstTDRSchema,
    cast_value_to_tdr_column,
    compare_table_schemas,
    parse_tdr_schema,
)

PERSON_TABLE = {
    "name": "person",
    "columns": [
        {"name": "person_id", "datatype": "int64", "required": True},
        {"name": "gender", "datatype": "string"},
        {"name": "birth_date", "datatype": "date"},
        {"name": "aliases", "datatype": "string", "array_of": True},
        {"name": "cram", "datatype": "fileref"},
    ],
    "primaryKey": ["person_id"],
}
VISIT_TABLE = {
    "name": "visit",
    "columns": [
        {"name": "visit_id", "datatype": "int64"},
        {"name": "person_id", "datatype": "int64"},
    ],
    "primaryKey": ["visit_id"],
}
RELATIONSHIP = {
    "name": "visit_person",
    "from": {"table": "visit", "column": "person_id"},
    "to": {"table": "person", "column": "person_id"},
}


class TestParseTdrSchema:
    def test_schema_object_is_normalized(self):
        parsed = parse_tdr_schema({"tables": [PERSON_TABLE, VISIT_TABLE], "relationships": [RELATIONSHIP]})
        assert [table["name"] for table in parsed["tables"]] == ["person", "visit"]
        assert parsed["tables"][0]["columns"][1] == {
            "name": "gender", "datatype": "string", "array_of": False, "required": False
        }
        assert parsed["tables"][0]["primaryKey"] == ["person_id"]
        assert parsed["relationships"] == [RELATIONSHIP]

    def test_bare_list_of_tables_is_accepted(self):
        parsed = parse_tdr_schema([PERSON_TABLE])
        assert [table["name"] for table in parsed["tables"]] == ["person"]
        assert parsed["relationships"] == []

    def test_schema_nested_under_schema_key_is_accepted(self):
        parsed = parse_tdr_schema({"name": "my_dataset", "schema": {"tables": [VISIT_TABLE]}})
        assert [table["name"] for table in parsed["tables"]] == ["visit"]

    def test_tdr_only_keys_are_dropped(self):
        table = dict(VISIT_TABLE, row_count=10, rowCount=10)
        parsed = parse_tdr_schema([table])
        assert "row_count" not in parsed["tables"][0]
        assert "rowCount" not in parsed["tables"][0]

    @pytest.mark.parametrize("schema", [{"relationships": []}, "not a schema", {"schema": "x"}])
    def test_not_a_schema_raises(self, schema):
        with pytest.raises(TDRSchemaValidationError, match="'tables'"):
            parse_tdr_schema(schema)

    def test_bad_datatype_raises(self):
        table = {"name": "t", "columns": [{"name": "c", "datatype": "STRINGY"}]}
        with pytest.raises(TDRSchemaValidationError, match="not a valid TDR schema"):
            parse_tdr_schema([table])

    def test_every_structural_problem_is_reported(self):
        bad_table = {
            "name": "person",
            "columns": [{"name": "id", "datatype": "string"}, {"name": "id", "datatype": "string"}],
            "primaryKey": ["person_id"],
        }
        with pytest.raises(TDRSchemaValidationError) as e:
            parse_tdr_schema({"tables": [PERSON_TABLE, bad_table], "relationships": [RELATIONSHIP, RELATIONSHIP]})
        message = str(e.value)
        assert "Table name(s) used more than once: ['person']" in message
        assert "column name(s) used more than once: ['id']" in message
        assert "primary key column(s) that are not columns: ['person_id']" in message
        assert "Relationship name(s) used more than once: ['visit_person']" in message

    def test_misspelled_keys_raise(self):
        table = {
            "name": "t",
            "columns": [{"name": "c", "datatype": "string", "arrayOf": True}],
            "primary_key": ["c"],
        }
        with pytest.raises(TDRSchemaValidationError) as e:
            parse_tdr_schema({"tables": [table], "relationship": []})
        message = str(e.value)
        assert "schema: 'relationship'" in message
        assert "table 't': 'primary_key'" in message
        assert "table 't' column 'c': 'arrayOf'" in message

    def test_tdr_dataset_info_keys_are_allowed(self):
        table = dict(VISIT_TABLE, partitionMode="none", datePartitionOptions=None, intPartitionOptions=None,
                     rowCount=3)
        assert parse_tdr_schema({"tables": [table], "relationships": [], "assets": []})["tables"][0]["name"] == "visit"

    def test_table_without_columns_raises(self):
        with pytest.raises(TDRSchemaValidationError, match="has no columns"):
            parse_tdr_schema([{"name": "empty", "columns": []}])


class TestCompareTableSchemas:
    def test_matching_tables_have_no_differences(self):
        existing = {
            "name": "visit",
            "columns": [
                {"name": "visit_id", "datatype": "int64", "array_of": False, "required": False},
                {"name": "person_id", "datatype": "int64", "array_of": False, "required": False},
            ],
            "primaryKey": ["visit_id"],
            "partitionMode": "none",
        }
        assert compare_table_schemas(VISIT_TABLE, existing) == []

    def test_differences_are_listed(self):
        existing = {
            "name": "visit",
            "columns": [
                {"name": "visit_id", "datatype": "string", "array_of": False, "required": False},
                {"name": "extra", "datatype": "string", "array_of": False, "required": False},
            ],
            "primaryKey": [],
        }
        differences = compare_table_schemas(VISIT_TABLE, existing)
        assert differences == [
            "column 'visit_id' has datatype=int64 in the provided schema but datatype=string in the dataset table",
            "column 'person_id' is in the provided schema but not in the dataset table",
            "column 'extra' is in the dataset table but not in the provided schema",
            "primary key is ['visit_id'] in the provided schema but [] in the dataset table",
        ]


class TestComparePrimaryKeyOnlyWhenGiven:
    def test_schema_without_primary_key_does_not_compare_it(self):
        # e.g. a schema written by the GetTdrSchemaJson workflow, which has no primaryKey
        existing = {"name": "visit", "columns": [
            {"name": "visit_id", "datatype": "int64"}, {"name": "person_id", "datatype": "int64"}
        ], "primaryKey": ["visit_id"]}
        provided = {"name": "visit", "columns": VISIT_TABLE["columns"]}
        assert compare_table_schemas(provided, existing) == []

    def test_explicit_empty_primary_key_is_compared(self):
        existing = {"name": "visit", "columns": VISIT_TABLE["columns"], "primaryKey": ["visit_id"]}
        provided = {"name": "visit", "columns": VISIT_TABLE["columns"], "primaryKey": []}
        assert compare_table_schemas(provided, existing) == [
            "primary key is [] in the provided schema but ['visit_id'] in the dataset table"
        ]


class TestCastValueToTdrColumn:
    @pytest.mark.parametrize("value,datatype,expected", [
        ("3", "int64", 3),
        (" -3 ", "integer", -3),
        (3.0, "int64", 3),
        ("3.0", "int64", 3),
        ("1e3", "int64", 1000),
        ("9007199254740993.0", "int64", 9007199254740993),
        ("2024-01-31T13:45:00.123456", "datetime", "2024-01-31T13:45:00.123456"),
        ("1.5", "float64", 1.5),
        (2, "float", 2.0),
        ("1.10", "numeric", "1.10"),
        ("TRUE", "boolean", True),
        ("no", "boolean", False),
        (0, "boolean", False),
        (5, "string", "5"),
        (False, "string", "false"),
        ("007", "string", "007"),
        ("2024-01-31", "date", "2024-01-31"),
        ("2024-01-31T00:00:00", "date", "2024-01-31"),
        ("2024-01-31 13:45:00", "datetime", "2024-01-31T13:45:00"),
        ("2024-01-31", "datetime", "2024-01-31T00:00:00"),
        ("2024-01-31T13:45:00Z", "timestamp", "2024-01-31T13:45:00+00:00"),
        ("13:45", "time", "13:45:00"),
        ("gs://bucket/file.cram", "fileref", "gs://bucket/file.cram"),
        ("8f6a3c5e-0d4e-4a1b-9c3d-2e1f0a9b8c7d", "fileref", "8f6a3c5e-0d4e-4a1b-9c3d-2e1f0a9b8c7d"),
        ("gs://bucket/file.cram", "string", "gs://bucket/file.cram"),
        ({"a": 1}, "record", {"a": 1}),
    ])
    def test_lossless_casts(self, value, datatype, expected):
        assert cast_value_to_tdr_column(value, {"datatype": datatype, "array_of": False}) == expected

    @pytest.mark.parametrize("value,datatype,reason", [
        ("abc", "int64", "not a number"),
        (3.5, "int64", "decimal part"),
        ("3.5", "int64", "decimal part"),
        ("1.0000000000000001", "int64", "decimal part"),
        ("1e999999", "int64", "too large"),
        ("1_000", "int64", "not a number"),
        ("1_000", "numeric", "not a number"),
        ("NaN", "numeric", "not a number"),
        ("2024-01-31T13:45:00.1234567", "datetime", "more than 6 decimal places"),
        ("2024-01-31T13:45:00.1234567Z", "timestamp", "more than 6 decimal places"),
        ("13:45:00.1234567", "time", "more than 6 decimal places"),
        (True, "int64", "not an integer"),
        (2 ** 63, "int64", "too large"),
        ("nan", "float64", "NaN"),
        ("maybe", "boolean", "expected true/false"),
        (2, "boolean", "expected true/false"),
        ("31/01/2024", "date", "expected a date"),
        ("2024-01-31T13:45:00", "date", "time of day"),
        ("2024-01-31T00:00:00Z", "date", "time zone"),
        ("2024-01-31T13:45:00+02:00", "date", "time zone"),
        ("2024-01-31T13:45:00+02:00", "datetime", "time zone"),
        ("noon", "time", "expected a time"),
        ("/local/file.cram", "fileref", "gs:// path"),
        ({"a": 1}, "string", "cannot be made a string"),
    ])
    def test_casts_that_would_change_the_value_raise(self, value, datatype, reason):
        with pytest.raises(ValueError, match=reason):
            cast_value_to_tdr_column(value, {"datatype": datatype, "array_of": False})

    @pytest.mark.parametrize("value", [None, "", "   ", float("nan"), []])
    def test_empty_values_become_none(self, value):
        assert cast_value_to_tdr_column(value, {"datatype": "int64"}) is None

    def test_array_column_casts_each_item_and_drops_empty_ones(self):
        column = {"datatype": "int64", "array_of": True}
        assert cast_value_to_tdr_column(["1", 2, None, ""], column) == [1, 2]

    def test_array_column_parses_json_array_string(self):
        column = {"datatype": "string", "array_of": True}
        assert cast_value_to_tdr_column('["a", "b"]', column) == ["a", "b"]

    def test_array_column_wraps_single_value(self):
        assert cast_value_to_tdr_column("a", {"datatype": "string", "array_of": True}) == ["a"]

    def test_array_column_with_invalid_json_raises(self):
        with pytest.raises(ValueError, match="not a valid JSON array"):
            cast_value_to_tdr_column('["a",', {"datatype": "string", "array_of": True})

    def test_list_of_one_value_fits_non_array_column(self):
        assert cast_value_to_tdr_column(["5"], {"datatype": "int64", "array_of": False}) == 5

    def test_list_of_several_values_does_not_fit_non_array_column(self):
        with pytest.raises(ValueError, match="not an array"):
            cast_value_to_tdr_column(["5", "6"], {"datatype": "int64", "array_of": False})

    def test_array_of_not_given_follows_the_value(self):
        assert cast_value_to_tdr_column(["1", "2"], {"datatype": "int64"}) == [1, 2]
        assert cast_value_to_tdr_column("1", {"datatype": "int64"}) == 1


class TestValidateRowsAgainstTdrSchema:
    def test_valid_rows_are_cast_and_pass(self):
        validator = ValidateRowsAgainstTDRSchema(PERSON_TABLE)
        rows = [
            {"person_id": "1", "gender": "F", "birth_date": "1990-05-01", "aliases": "a", "cram": ""},
            {"person_id": "2", "gender": None, "birth_date": "", "aliases": '["b", "c"]', "cram": "gs://b/f.cram"},
        ]
        cast_rows = list(validator.validate(rows))
        assert cast_rows == [
            {"person_id": 1, "gender": "F", "birth_date": "1990-05-01", "aliases": ["a"]},
            {"person_id": 2, "aliases": ["b", "c"], "cram": "gs://b/f.cram"},
        ]
        assert validator.is_valid
        assert validator.row_count == 2
        assert validator.error_message() is None
        validator.raise_if_invalid()

    def test_every_problem_is_collected_into_one_message(self):
        validator = ValidateRowsAgainstTDRSchema(PERSON_TABLE, max_examples=2)
        rows = [
            {"person_id": "1", "birth_date": "not a date", "unknown": "x"},
            {"person_id": "", "birth_date": "1990-13-01"},
            {"person_id": "3", "birth_date": "1990-01-01T10:00:00", "unknown": ""},
            {"person_id": "4", "birth_date": "01/01/1990"},
        ]
        list(validator.validate(rows))
        assert not validator.is_valid
        with pytest.raises(TDRSchemaValidationError) as e:
            validator.raise_if_invalid()
        message = str(e.value)
        assert message.startswith("Data for table 'person' does not match its TDR schema (4 row(s) checked):")
        assert "- column 'birth_date' has values that cannot be made date: 4 row(s)" in message
        assert "e.g. row 1 (person_id='1'): 'not a date' (expected a date like 2024-01-31)" in message
        assert "... and 2 more" in message
        assert "- column 'person_id' is part of the primary key but is empty: 1 row(s)" in message
        # an empty value in a column that is not in the table is not a problem
        assert "- column 'unknown' is not a column in the table: 1 row(s)" in message

    def test_required_column_missing_from_row(self):
        table = {"name": "t", "columns": [{"name": "a", "datatype": "string", "required": True}]}
        validator = ValidateRowsAgainstTDRSchema(table)
        validator.cast_row({})
        assert "- column 'a' is required but is empty: 1 row(s)" in validator.error_message()
        assert "e.g. row 1" in validator.error_message()

    def test_extra_columns_can_be_allowed(self):
        validator = ValidateRowsAgainstTDRSchema(VISIT_TABLE, allow_extra_columns=True)
        # left out rather than passed on, so e.g. a gs:// path in it is not loaded into TDR as a file
        assert validator.cast_row({"visit_id": "1", "note": "gs://b/f.txt"}) == {"visit_id": 1}
        assert validator.is_valid

    def test_values_with_no_header_are_reported(self):
        # csv.DictReader puts extra values of a row under None
        validator = ValidateRowsAgainstTDRSchema(VISIT_TABLE)
        # a value that cannot be cast is left as it was; the None key is not passed on
        assert validator.cast_row({"visit_id": "10", "person_id": "x", None: ["EXTRA"]}) == {
            "visit_id": 10, "person_id": "x"
        }
        message = validator.error_message()
        assert "- (values with no header) the row has more values than the header has columns: 1 row(s)" in message
        assert "- column 'person_id' has values that cannot be made int64: 1 row(s)" in message

    def test_array_column_problem_names_the_array_type(self):
        validator = ValidateRowsAgainstTDRSchema(PERSON_TABLE)
        validator.cast_row({"person_id": 1, "aliases": [{"a": 1}]})
        assert "column 'aliases' has values that cannot be made an array of string" in validator.error_message()
