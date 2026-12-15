"""
Load a user-provided TDR schema and check (and cast) data against it.

Used when data is ingested into tables defined by a schema the user provides, instead of a schema inferred from the
data. Everything here only reads and reports: nothing talks to TDR.
"""

import json
import logging
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Iterable, Iterator, Optional, Union

from pydantic import ValidationError

from ..tdr_api_schema.create_dataset_schema import Schema

INT64_MIN = -(2 ** 63)
"""@private"""
INT64_MAX = 2 ** 63 - 1
"""@private"""
INT_STRING_PATTERN = re.compile(r"^[+-]?\d+$")
"""@private"""
UUID_PATTERN = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
"""@private"""
TRUE_STRINGS = {"true", "t", "yes", "y", "1"}
"""@private"""
FALSE_STRINGS = {"false", "f", "no", "n", "0"}
"""@private"""
COLUMN_KEYS_TO_COMPARE = ("datatype", "array_of", "required")
"""@private"""
NUMERIC_STRING_PATTERN = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
"""@private"""
TOO_PRECISE_SECONDS_PATTERN = re.compile(r":\d{2}[.,]\d{7,}")
"""@private"""
# The keys TDR uses. Anything else is most likely a typo (e.g. 'primary_key' or 'arrayOf'), which would otherwise be
# silently ignored and give a table that is not what was meant
ALLOWED_TABLE_KEYS = {
    "name", "columns", "primaryKey", "partitionMode", "datePartitionOptions", "intPartitionOptions", "rowCount",
    "row_count",
}
"""@private"""
ALLOWED_COLUMN_KEYS = {"name", "datatype", "array_of", "required"}
"""@private"""
ALLOWED_RELATIONSHIP_KEYS = {"name", "from", "to"}
"""@private"""
ALLOWED_SCHEMA_KEYS = {"tables", "relationships", "assets"}
"""@private"""
NO_HEADER_COLUMN = "(values with no header)"
"""@private"""


class TDRSchemaValidationError(ValueError):
    """Raised when a schema, or data checked against a schema, is not valid. The message says why."""


def _normalize_column(column: dict) -> dict:
    """Return a column with only the keys TDR uses, filling in the defaults TDR uses for array_of and required."""
    return {
        "name": column["name"],
        "datatype": column["datatype"],
        "array_of": bool(column.get("array_of") or False),
        "required": bool(column.get("required") or False),
    }


def normalize_table(table: dict) -> dict:
    """
    Return a copy of a TDR table definition with its columns normalized (see `_normalize_column`).

    Used so a table from a provided schema can be compared with the same table as TDR returns it.

    **Args:**
    - table (dict): A TDR table definition, with at least `name` and `columns`.

    **Returns:**
    - dict: The table, with each column holding only `name`, `datatype`, `array_of` and `required`.
    """
    normalized = dict(table)
    normalized["columns"] = [_normalize_column(column) for column in table["columns"]]
    return normalized


def parse_tdr_schema(schema: Union[dict, list]) -> dict:
    """
    Validate a user-provided TDR schema and return it in the form the TDR updateSchema endpoint takes.

    Accepts any of:
    - a TDR dataset schema object: `{"tables": [...], "relationships": [...]}`
    - an object holding one under `schema`, such as a dataset create request or TDR's dataset info
    - a bare list of tables, which is what the GetTdrSchemaJson workflow writes

    Assets are ignored, since they cannot be added through updateSchema.

    **Args:**
    - schema (Union[dict, list]): The schema, already loaded from JSON.

    **Returns:**
    - dict: `{"tables": [...], "relationships": [...]}`, with each column holding `name`, `datatype`, `array_of`
        and `required`.

    **Raises:**
    - TDRSchemaValidationError: If the schema is not a valid TDR schema. Every problem found is in the message.
    """
    if isinstance(schema, dict) and isinstance(schema.get("schema"), dict):
        schema = schema["schema"]
    if isinstance(schema, list):
        schema = {"tables": schema}
    if not isinstance(schema, dict) or "tables" not in schema:
        raise TDRSchemaValidationError(
            "The schema must be a TDR schema object with a 'tables' list (optionally with 'relationships'), "
            "or a list of tables"
        )
    unknown_keys = _find_unknown_keys(schema)
    if unknown_keys:
        raise TDRSchemaValidationError(
            "The schema has keys TDR does not use (check the spelling):\n- " + "\n- ".join(unknown_keys)
        )

    try:
        validated = Schema.model_validate(schema)
    except ValidationError as e:
        raise TDRSchemaValidationError(f"The schema is not a valid TDR schema:\n{e}")

    dumped = validated.model_dump(mode="json", by_alias=True, exclude_none=True)
    tables = []
    for table in dumped["tables"]:
        table.pop("row_count", None)
        tables.append(normalize_table(table))
    relationships = dumped.get("relationships") or []

    problems = []
    table_names = [table["name"] for table in tables]
    duplicate_tables = sorted({name for name in table_names if table_names.count(name) > 1})
    if duplicate_tables:
        problems.append(f"Table name(s) used more than once: {duplicate_tables}")
    for table in tables:
        column_names = [column["name"] for column in table["columns"]]
        if not column_names:
            problems.append(f"Table '{table['name']}' has no columns")
        duplicate_columns = sorted({name for name in column_names if column_names.count(name) > 1})
        if duplicate_columns:
            problems.append(f"Table '{table['name']}' has column name(s) used more than once: {duplicate_columns}")
        missing_keys = [key for key in table.get("primaryKey") or [] if key not in column_names]
        if missing_keys:
            problems.append(f"Table '{table['name']}' has primary key column(s) that are not columns: {missing_keys}")
    relationship_names = [relationship["name"] for relationship in relationships]
    duplicate_relationships = sorted({name for name in relationship_names if relationship_names.count(name) > 1})
    if duplicate_relationships:
        problems.append(f"Relationship name(s) used more than once: {duplicate_relationships}")
    if problems:
        raise TDRSchemaValidationError("The schema is not valid:\n- " + "\n- ".join(problems))

    return {"tables": tables, "relationships": relationships}


def _unknown(item: Any, allowed: set[str], where: str) -> list[str]:
    if not isinstance(item, dict):
        return []
    return [f"{where}: '{key}' (expected one of {sorted(allowed)})" for key in item if key not in allowed]


def _find_unknown_keys(schema: dict) -> list[str]:
    """List every key in a schema that TDR does not use. Only looks at dicts; pydantic reports wrong types."""
    unknown = _unknown(schema, ALLOWED_SCHEMA_KEYS, "schema")
    tables = schema.get("tables")
    for table in tables if isinstance(tables, list) else []:
        if not isinstance(table, dict):
            continue
        name = table.get("name", "?")
        unknown += _unknown(table, ALLOWED_TABLE_KEYS, f"table '{name}'")
        columns = table.get("columns")
        for column in columns if isinstance(columns, list) else []:
            column_name = column.get("name", "?") if isinstance(column, dict) else "?"
            unknown += _unknown(column, ALLOWED_COLUMN_KEYS, f"table '{name}' column '{column_name}'")
    relationships = schema.get("relationships")
    for relationship in relationships if isinstance(relationships, list) else []:
        if isinstance(relationship, dict):
            unknown += _unknown(
                relationship, ALLOWED_RELATIONSHIP_KEYS, f"relationship '{relationship.get('name', '?')}'"
            )
    return unknown


def compare_table_schemas(expected_table: dict, existing_table: dict) -> list[str]:
    """
    List the differences between a table in a provided schema and the same table already in a dataset.

    **Args:**
    - expected_table (dict): The table as the provided schema defines it.
    - existing_table (dict): The table as it is in the dataset.

    **Returns:**
    - list[str]: One readable line per difference. Empty if the two match. The primary key is only compared if
        the expected table has one (an explicit empty list counts).
    """
    differences = []
    expected_columns = {column["name"]: column for column in normalize_table(expected_table)["columns"]}
    existing_columns = {column["name"]: column for column in normalize_table(existing_table)["columns"]}
    for name, expected_column in expected_columns.items():
        existing_column = existing_columns.get(name)
        if existing_column is None:
            differences.append(f"column '{name}' is in the provided schema but not in the dataset table")
            continue
        for key in COLUMN_KEYS_TO_COMPARE:
            if expected_column[key] != existing_column[key]:
                differences.append(
                    f"column '{name}' has {key}={expected_column[key]} in the provided schema but "
                    f"{key}={existing_column[key]} in the dataset table"
                )
    for name in existing_columns:
        if name not in expected_columns:
            differences.append(f"column '{name}' is in the dataset table but not in the provided schema")
    # Only compared if the provided schema says what the primary key is, since e.g. the GetTdrSchemaJson workflow
    # leaves it out
    expected_primary_key = expected_table.get("primaryKey")
    existing_primary_key = existing_table.get("primaryKey") or []
    if expected_primary_key is not None and expected_primary_key != existing_primary_key:
        differences.append(
            f"primary key is {expected_primary_key} in the provided schema but {existing_primary_key} in the "
            "dataset table"
        )
    return differences


def _is_empty(value: Any) -> bool:
    """Whether a value counts as no value: None, an empty or whitespace-only string, NaN or an empty list."""
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    if isinstance(value, float):
        return math.isnan(value)
    if isinstance(value, (list, tuple)):
        return len(value) == 0
    return False


def _cast_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("a true/false value is not an integer")
    if isinstance(value, int):
        result = value
    elif isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            raise ValueError("it has a decimal part, so it would change if made an integer")
        result = int(value)
    elif isinstance(value, str):
        stripped = value.strip()
        if INT_STRING_PATTERN.match(stripped):
            result = int(stripped)
        else:
            # Decimal rather than float, so e.g. '1.0000000000000001' is not rounded to 1
            if not NUMERIC_STRING_PATTERN.match(stripped):
                raise ValueError("it is not a number")
            decimal_value = Decimal(stripped)
            if decimal_value.adjusted() > 19:
                # Checked before converting, so e.g. '1e999999' does not build an enormous integer
                raise ValueError("it is too large for a 64-bit integer")
            if decimal_value != decimal_value.to_integral_value():
                raise ValueError("it has a decimal part, so it would change if made an integer")
            result = int(decimal_value)
    else:
        raise ValueError(f"a {type(value).__name__} cannot be made an integer")
    if not INT64_MIN <= result <= INT64_MAX:
        raise ValueError("it is too large for a 64-bit integer")
    return result


def _cast_float(value: Any) -> float:
    if isinstance(value, bool):
        raise ValueError("a true/false value is not a number")
    if isinstance(value, (int, float)):
        result = float(value)
    elif isinstance(value, str):
        try:
            result = float(value.strip())
        except ValueError:
            raise ValueError("it is not a number")
    else:
        raise ValueError(f"a {type(value).__name__} cannot be made a number")
    if not math.isfinite(result):
        raise ValueError("NaN and infinity cannot be ingested")
    return result


def _cast_numeric(value: Any) -> Union[int, float, str]:
    if isinstance(value, bool):
        raise ValueError("a true/false value is not a number")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return _cast_float(value)
    if isinstance(value, str):
        stripped = value.strip()
        # Stricter than Decimal, which also accepts e.g. '1_000' and 'NaN' that TDR would reject
        if not NUMERIC_STRING_PATTERN.match(stripped):
            raise ValueError("it is not a number")
        # Sent as a string so no precision is lost
        return stripped
    raise ValueError(f"a {type(value).__name__} cannot be made a number")


def _cast_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in TRUE_STRINGS:
            return True
        if lowered in FALSE_STRINGS:
            return False
    raise ValueError("expected true/false (also accepted: t/f, yes/no, y/n, 1/0)")


def _check_seconds_precision(value: str) -> None:
    if TOO_PRECISE_SECONDS_PATTERN.search(value):
        raise ValueError("it has more than 6 decimal places of seconds, which would be cut off")


def _parse_datetime_string(value: str) -> datetime:
    stripped = value.strip()
    _check_seconds_precision(stripped)
    # Python before 3.11 does not accept a trailing Z, so swap it for the offset it means
    if stripped.endswith(("Z", "z")):
        stripped = stripped[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(stripped)
    except ValueError:
        raise ValueError("expected an ISO 8601 date and time, like 2024-01-31T13:45:00")


def _cast_date(value: Any) -> str:
    if isinstance(value, datetime):
        parsed: Union[date, datetime] = value
    elif isinstance(value, date):
        return value.isoformat()
    elif isinstance(value, str):
        try:
            return date.fromisoformat(value.strip()).isoformat()
        except ValueError:
            try:
                parsed = _parse_datetime_string(value)
            except ValueError:
                raise ValueError("expected a date like 2024-01-31")
    else:
        raise ValueError(f"a {type(value).__name__} cannot be made a date")
    if isinstance(parsed, datetime):
        if parsed.tzinfo is not None:
            raise ValueError("it has a time zone, which a date column cannot hold")
        if parsed.time() != time(0, 0):
            raise ValueError("it has a time of day, which would be lost in a date column")
        return parsed.date().isoformat()
    return parsed.isoformat()


def _cast_datetime(value: Any, allow_timezone: bool) -> str:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    elif isinstance(value, str):
        parsed = _parse_datetime_string(value)
    else:
        raise ValueError(f"a {type(value).__name__} cannot be made a date and time")
    if parsed.tzinfo is not None and not allow_timezone:
        raise ValueError("it has a time zone, which a datetime column cannot hold (use a timestamp column instead)")
    return parsed.isoformat()


def _cast_time(value: Any) -> str:
    if isinstance(value, time):
        parsed = value
    elif isinstance(value, str):
        _check_seconds_precision(value)
        try:
            parsed = time.fromisoformat(value.strip())
        except ValueError:
            raise ValueError("expected a time like 13:45:00")
    else:
        raise ValueError(f"a {type(value).__name__} cannot be made a time")
    if parsed.tzinfo is not None:
        raise ValueError("it has a time zone, which a time column cannot hold")
    return parsed.isoformat()


def _cast_string(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    raise ValueError(f"a {type(value).__name__} cannot be made a string")


def _cast_fileref(value: Any) -> str:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith("gs://") or UUID_PATTERN.match(stripped):
            return stripped
    raise ValueError("expected a gs:// path (or the id of a file already in TDR)")


def _cast_scalar(value: Any, datatype: str) -> Any:
    """Cast one (non-list) value to a TDR datatype. Raises a ValueError saying why if it cannot be done losslessly."""
    if datatype in ("string", "text"):
        return _cast_string(value)
    if datatype in ("int64", "integer"):
        return _cast_int(value)
    if datatype in ("float64", "float"):
        return _cast_float(value)
    if datatype == "numeric":
        return _cast_numeric(value)
    if datatype == "boolean":
        return _cast_bool(value)
    if datatype == "date":
        return _cast_date(value)
    if datatype == "datetime":
        return _cast_datetime(value, allow_timezone=False)
    if datatype == "timestamp":
        return _cast_datetime(value, allow_timezone=True)
    if datatype == "time":
        return _cast_time(value)
    if datatype == "fileref":
        return _cast_fileref(value)
    if datatype in ("dirref", "bytes"):
        if isinstance(value, str):
            return value
        raise ValueError(f"a {type(value).__name__} cannot be ingested into a {datatype} column")
    # record, or any datatype added later, is passed through as is
    return value


def _to_list(value: Any) -> list:
    """Turn a value for an array column into a list: lists as is, a JSON array string parsed, anything else wrapped."""
    if isinstance(value, (list, tuple)):
        return list(value)
    if isinstance(value, str) and value.strip().startswith("["):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            raise ValueError("it starts with '[' but is not a valid JSON array")
        if isinstance(parsed, list):
            return parsed
    return [value]


def cast_value_to_tdr_column(value: Any, column: dict) -> Any:
    """
    Cast a value to fit a TDR column, only where that can be done without changing the value.

    For example `"3"` and `3.0` become `3` for an int64 column, but `3.5` cannot. Dates, datetimes and times are
    returned as ISO 8601 strings. For an array column a list is kept, a JSON array string such as `'["a", "b"]'` is
    parsed, and a single value becomes a one-item list; each item is then cast and empty items are dropped.

    Empty values (None, empty strings, NaN, empty lists) are returned as None. Whether an empty value is allowed
    (`required`) is not checked here.

    **Args:**
    - value (Any): The value to cast.
    - column (dict): The TDR column: `datatype` and optionally `array_of`. If `array_of` is missing, a list value is
        treated as an array and anything else as a single value.

    **Returns:**
    - Any: The cast value.

    **Raises:**
    - ValueError: If the value cannot be cast. The message says why.
    """
    if _is_empty(value):
        return None
    datatype = str(column["datatype"]).lower()
    array_of = column.get("array_of")
    if array_of is None:
        array_of = isinstance(value, (list, tuple))
    if array_of:
        items = [item for item in _to_list(value) if not _is_empty(item)]
        if not items:
            return None
        return [_cast_scalar(item, datatype) for item in items]
    if isinstance(value, (list, tuple)):
        non_empty = [item for item in value if not _is_empty(item)]
        if len(non_empty) > 1:
            raise ValueError("it is a list of several values, but the column is not an array")
        if not non_empty:
            return None
        value = non_empty[0]
    return _cast_scalar(value, datatype)


@dataclass
class _Problem:
    """How many rows have one kind of problem with one column, with a few examples."""

    description: str
    count: int = 0
    examples: list[str] = field(default_factory=list)


class ValidateRowsAgainstTDRSchema:
    """
    Check rows of data against a TDR table definition, casting each value to its column's type as it goes.

    Rows are passed through lazily (see `validate`), so a large file can be checked while it is read without
    holding it in memory. Every problem is collected rather than stopping at the first, so one error message can
    say everything that needs fixing.

    Problems found:
    - a column in the data that is not in the table (unless `allow_extra_columns`). TDR would silently drop it.
    - an empty value in a required or primary key column
    - a value that cannot be cast to its column's type without changing it (see `cast_value_to_tdr_column`)
    """

    def __init__(
            self,
            table_schema: dict,
            allow_extra_columns: bool = False,
            max_examples: int = 5,
    ):
        """
        Initialize the ValidateRowsAgainstTDRSchema class.

        **Args:**
        - table_schema (dict): The TDR table definition (`name`, `columns` and optionally `primaryKey`).
        - allow_extra_columns (bool, optional): Whether columns in the data that are not in the table are allowed.
                They are logged once and left out of the cast rows, so they are not ingested (and gs:// paths in
                them are not loaded as files). Defaults to `False`.
        - max_examples (int, optional): How many example rows to list for each problem. Defaults to `5`.
        """
        self.table_name = table_schema["name"]
        """@private"""
        self.columns = {column["name"]: column for column in normalize_table(table_schema)["columns"]}
        """@private"""
        self.primary_key = list(table_schema.get("primaryKey") or [])
        """@private"""
        self.required_columns = [
            name for name, column in self.columns.items() if column["required"] or name in self.primary_key
        ]
        """@private"""
        self.allow_extra_columns = allow_extra_columns
        """@private"""
        self.max_examples = max_examples
        """@private"""
        self.row_count = 0
        """The number of rows checked so far."""
        self._problems: dict[tuple[str, str], _Problem] = {}
        self._logged_extra_columns: set[str] = set()

    def _row_label(self, row: dict) -> str:
        if self.primary_key:
            key_values = ", ".join(f"{key}={row.get(key)!r}" for key in self.primary_key)
            return f"row {self.row_count} ({key_values})"
        return f"row {self.row_count}"

    def _add_problem(self, column: str, description: str, example: str) -> None:
        problem = self._problems.setdefault((column, description), _Problem(description=description))
        problem.count += 1
        if len(problem.examples) < self.max_examples:
            problem.examples.append(example)

    def cast_row(self, row: dict) -> dict:
        """
        Check one row and return it with its values cast to the table's column types.

        Problems are recorded (see `error_message`) rather than raised. A value that cannot be cast is left as is.

        **Args:**
        - row (dict): The row, keyed by column name.

        **Returns:**
        - dict: The row with each value cast, and empty values and columns not in the table removed.
        """
        self.row_count += 1
        cast_row = {}
        for column_name, value in row.items():
            if column_name is None:
                # csv.DictReader puts the values of a row with more fields than the header under None
                if not _is_empty(value):
                    self._add_problem(
                        NO_HEADER_COLUMN, "the row has more values than the header has columns", self._row_label(row)
                    )
                continue
            column = self.columns.get(column_name)
            if column is None:
                if _is_empty(value):
                    continue
                if self.allow_extra_columns:
                    if column_name not in self._logged_extra_columns:
                        logging.warning(
                            f"Column '{column_name}' is not in table '{self.table_name}' and will not be ingested"
                        )
                        self._logged_extra_columns.add(column_name)
                else:
                    self._add_problem(column_name, "is not a column in the table", self._row_label(row))
                continue
            try:
                cast_value = cast_value_to_tdr_column(value, column)
            except ValueError as e:
                self._add_problem(
                    column_name,
                    f"has values that cannot be made {self._type_label(column)}",
                    f"{self._row_label(row)}: {value!r} ({e})"
                )
                cast_row[column_name] = value
                continue
            if cast_value is not None:
                cast_row[column_name] = cast_value
        for column_name in self.required_columns:
            if column_name not in cast_row:
                reason = "is part of the primary key" if column_name in self.primary_key else "is required"
                self._add_problem(column_name, f"{reason} but is empty", self._row_label(row))
        return cast_row

    @staticmethod
    def _type_label(column: dict) -> str:
        if column["array_of"]:
            return f"an array of {column['datatype']}"
        return f"{column['datatype']}"

    def validate(self, rows: Iterable[dict]) -> Iterator[dict]:
        """
        Lazily check each row, yielding it cast to the table's column types.

        Call `raise_if_invalid` once every row has been read.

        **Args:**
        - rows (Iterable[dict]): The rows to check.

        **Yields:**
        - dict: Each row, cast (see `cast_row`).
        """
        for row in rows:
            yield self.cast_row(row)

    @property
    def is_valid(self) -> bool:
        """Whether no problems have been found so far."""
        return not self._problems

    def error_message(self) -> Optional[str]:
        """
        Describe every problem found so far, or return None if there are none.

        **Returns:**
        - Optional[str]: One line per column and problem, with how many rows have it and a few examples.
        """
        if not self._problems:
            return None
        lines = [
            f"Data for table '{self.table_name}' does not match its TDR schema "
            f"({self.row_count} row(s) checked):"
        ]
        for (column_name, _), problem in sorted(self._problems.items()):
            subject = column_name if column_name == NO_HEADER_COLUMN else f"column '{column_name}'"
            lines.append(f"- {subject} {problem.description}: {problem.count} row(s)")
            for example in problem.examples:
                lines.append(f"    e.g. {example}")
            if problem.count > len(problem.examples):
                lines.append(f"    ... and {problem.count - len(problem.examples)} more")
        return "\n".join(lines)

    def raise_if_invalid(self) -> None:
        """
        Raise if any problems have been found.

        **Raises:**
        - TDRSchemaValidationError: With `error_message` as its message.
        """
        message = self.error_message()
        if message:
            raise TDRSchemaValidationError(message)
