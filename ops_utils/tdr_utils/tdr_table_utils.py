"""Module for interacting with TDR tables."""
import json
import logging
import sys
from dataclasses import dataclass
from typing import Union

from ..tdr_utils.tdr_api_utils import TDR
from ..tdr_utils.tdr_schema_utils import InferTDRSchema
from ..tdr_utils.tdr_schema_validation_utils import (
    TDRSchemaValidationError,
    compare_table_schemas,
    parse_tdr_schema,
)


class SetUpTDRTables:
    """A class to set up TDR tables by comparing and updating schemas."""

    def __init__(
            self,
            tdr: TDR,
            dataset_id: str,
            table_info_dict: dict,
            all_fields_non_required: bool = False,
            force_disparate_rows_to_string: bool = False,
            ignore_existing_schema_mismatch: bool = False,
            raise_on_mismatch: bool = False
    ):
        """
        Initialize the SetUpTDRTables class.

        **Args:**
        - tdr (`ops_utils.tdr_utils.tdr_api_utils.TDR`): An instance of the TDR class.
        - dataset_id (str): The ID of the dataset.
        - table_info_dict (dict): A dictionary containing table information. The `ingest_metadata` for each table
                can be a list of dicts, or an iterator of dicts (e.g. a generator) to infer the schema without
                holding all of the rows in memory.
        - all_fields_non_required (bool): A boolean indicating whether all columns are non-required.
        Defaults to `False`.
        - force_disparate_rows_to_string (bool): A boolean indicating whether disparate rows should be forced to
                string. Defaults to `False`.
        - ignore_existing_schema_mismatch (bool): A boolean indicating whether to not fail on data type not
                matching existing schema. Defaults to `False`.
        - raise_on_mismatch (bool): If an existing table does not match the data (and
                `ignore_existing_schema_mismatch` is not used), raise a `TDRSchemaValidationError` describing the
                differences instead of exiting with `sys.exit(1)`. Lets a caller skip the table and carry on.
                Defaults to `False`.
        """
        self.tdr = tdr
        """@private"""
        self.dataset_id = dataset_id
        """@private"""
        self.table_info_dict = table_info_dict
        """@private"""
        self.all_fields_non_required = all_fields_non_required
        """@private"""
        self.force_disparate_rows_to_string = force_disparate_rows_to_string
        """@private"""
        self.ignore_existing_schema_mismatch = ignore_existing_schema_mismatch
        """@private"""
        self.raise_on_mismatch = raise_on_mismatch
        """@private"""

    @staticmethod
    def _compare_table(reference_dataset_table: dict, target_dataset_table: list[dict], table_name: str) -> list[dict]:
        """
        Compare tables between two datasets.

        Args:
            reference_dataset_table (dict): The reference dataset table schema.
            target_dataset_table (list[dict]): The target dataset table schema.
            table_name (str): The name of the table being compared.

        Returns:
            list[dict]: A list of columns that need to be updated.
        """
        logging.info(f"Comparing table {reference_dataset_table['name']} to existing target table")
        columns_to_update = []
        # Convert target table to dict for easier comparison
        target_dataset_table_dict = {col["name"]: col for col in target_dataset_table}
        # Go through each column in reference table and see if it exists and if so, is it the same in target table
        for column_dict in reference_dataset_table["columns"]:
            # Check if column exists in target table already
            if column_dict["name"] not in target_dataset_table_dict.keys():
                column_dict["action"] = "add"
                columns_to_update.append(column_dict)
            else:
                # Check if column exists but is not set up the same
                if column_dict != target_dataset_table_dict[column_dict["name"]]:
                    column_dict["action"] = "modify"
                    logging.warning(
                        f'Column {column_dict["name"]} in table {table_name} does not match. Expected column info:\n'
                        f'{json.dumps(column_dict, indent=4)}\nexisting column info:\n'
                        f'{json.dumps(target_dataset_table_dict[column_dict["name"]], indent=4)}'
                    )
                    columns_to_update.append(column_dict)
        return columns_to_update

    def run(self) -> dict:
        """
        Run the setup process to ensure tables are created or updated as needed.

        **Returns:**
        - dict: A dictionary with table names as keys and column information as values.
        """
        dataset_info = self.tdr.get_dataset_info(dataset_id=self.dataset_id, info_to_include=["SCHEMA"]).json()
        existing_tdr_table_schema_info = {
            table_dict["name"]: table_dict["columns"]
            for table_dict in dataset_info["schema"]["tables"]
        }
        tables_to_create = []
        valid = True
        mismatches = []
        # Loop through all expected tables to see if exist and match schema. If not then create one.
        for ingest_table_name, ingest_table_dict in self.table_info_dict.items():
            primary_key = ingest_table_dict.get("primary_key")

            # Get TDR schema info for tables to ingest
            expected_tdr_schema_dict = InferTDRSchema(
                input_metadata=ingest_table_dict["ingest_metadata"],
                table_name=ingest_table_name,
                all_fields_non_required=self.all_fields_non_required,
                primary_key=primary_key,
                allow_disparate_data_types_in_column=self.force_disparate_rows_to_string,
            ).infer_schema()

            # If unique id then add to table json
            if primary_key:
                expected_tdr_schema_dict["primaryKey"] = [ingest_table_dict["primary_key"]]

            # add table to ones to create if it does not exist
            if ingest_table_name not in existing_tdr_table_schema_info:
                # Ensure there is columns in table before adding to list
                if expected_tdr_schema_dict['columns']:
                    tables_to_create.append(expected_tdr_schema_dict)
            else:
                # Compare columns
                columns_to_update = self._compare_table(
                    reference_dataset_table=expected_tdr_schema_dict,
                    target_dataset_table=existing_tdr_table_schema_info[ingest_table_name],
                    table_name=ingest_table_name
                )
                if columns_to_update:
                    # If any updates needed nothing is done for whole ingest
                    valid = False
                    for column_to_update_dict in columns_to_update:
                        logging.warning(f"Column {column_to_update_dict['name']} needs updates in {ingest_table_name}")
                        action = "added to" if column_to_update_dict["action"] == "add" else "changed in"
                        mismatches.append(
                            f"column '{column_to_update_dict['name']}' would need to be {action} existing table "
                            f"'{ingest_table_name}' to match the data"
                        )
                else:
                    logging.info(f"Table {ingest_table_name} exists and is up to date")
        if valid:
            #  Does nothing with relationships for now
            if tables_to_create:
                tables_string = ", ".join(
                    [table["name"] for table in tables_to_create]
                )
                logging.info(f"Table(s) {tables_string} do not exist in dataset. Will attempt to create")
                self.tdr.update_dataset_schema(
                    dataset_id=self.dataset_id,
                    update_note=f"Creating tables in dataset {self.dataset_id}",
                    tables_to_add=tables_to_create
                )
            else:
                logging.info("All tables in dataset exist and are up to date")
        else:
            logging.warning("Tables do not appear to be valid")
            if self.ignore_existing_schema_mismatch:
                logging.warning("Ignoring schema mismatch because ignore_existing_schema_mismatch was used")
            else:
                logging.error(
                    "Tables need manual updating. If want to force through use ignore_existing_schema_mismatch."
                )
                if self.raise_on_mismatch:
                    raise TDRSchemaValidationError(
                        "The data does not match the existing TDR table schema. Update the table, or use "
                        "ignore_existing_schema_mismatch to ingest into the table as it is:\n- " + "\n- ".join(mismatches)
                    )
                sys.exit(1)
        # Return schema info for all existing tables after creation
        dataset_info = self.tdr.get_dataset_info(dataset_id=self.dataset_id, info_to_include=["SCHEMA"]).json()
        # Return dict with key being table name and value being dict of columns with key being
        # column name and value being column info
        return {
            table_dict["name"]: {
                column_dict["name"]: column_dict
                for column_dict in table_dict["columns"]
            }
            for table_dict in dataset_info["schema"]["tables"]
        }


class MatchSchemas:
    """A class to match schemas between two TDR datasets and add missing tables."""

    def __init__(self, orig_dataset_info: dict, dest_dataset_info: dict, dest_dataset_id: str, tdr: TDR):
        """
        Initialize the MatchSchemas class.

        Args:
            orig_dataset_info (dict): The original dataset information.
            dest_dataset_info (dict): The destination dataset information.
            dest_dataset_id (str): The ID of the destination dataset.
            tdr (TDR): An instance of the TDR class.
        """
        self.orig_dataset_info = orig_dataset_info
        self.dest_dataset_info = dest_dataset_info
        self.dest_dataset_id = dest_dataset_id
        self.tdr = tdr

    def run(self) -> None:
        """
        Run the process to match tables between the original and destination datasets and add missing tables.

        Returns:
            None
        """
        tables_to_update = []
        dest_tables = [table['name'] for table in self.dest_dataset_info["schema"]["tables"]]
        # If table exists already assumes it is the same schema
        for table in self.orig_dataset_info["schema"]["tables"]:
            if table['name'] not in dest_tables:
                logging.info(
                    f"Table {table['name']} not found in new dataset {self.dest_dataset_info['name']}. will add table"
                )
                tables_to_update.append(table)
        if tables_to_update:
            logging.info(
                f"Adding {len(tables_to_update)} tables to new dataset {self.dest_dataset_info['name']}"
            )
            self.tdr.update_dataset_schema(
                dataset_id=self.dest_dataset_id,
                tables_to_add=tables_to_update,
                update_note=f"Adding tables to dataset {self.dest_dataset_info['name']}"
            )

@dataclass
class TDRSchemaSetUpResult:
    """What `SetUpTDRTablesFromSchema.run` did, and the dataset's tables afterwards."""

    provided_tables: dict[str, dict]
    """Each table in the provided schema, by name."""
    dataset_tables: dict[str, dict]
    """Each table in the dataset after set up, by name, as TDR returns it."""
    created_tables: list[str]
    """The tables that were created."""
    added_relationships: list[str]
    """The relationships that were added."""
    table_differences: dict[str, list[str]]
    """For each table that was already in the dataset but does not match the provided schema, the differences."""

    def schema_info_for_ingest(self, table_name: str) -> dict:
        """
        Get a dataset table's columns in the form `BatchIngest` takes as `schema_info`.

        **Args:**
        - table_name (str): The table.

        **Returns:**
        - dict: Column name to column definition.
        """
        return {column["name"]: column for column in self.dataset_tables[table_name]["columns"]}


class SetUpTDRTablesFromSchema:
    """
    Set up a dataset's tables from a schema the user provides, instead of one inferred from the data.

    Every table in the schema that is not already in the dataset is created, whether or not there is data for it,
    and then every relationship in the schema that is not already in the dataset is added. Tables already in the
    dataset are never changed: if they differ from the provided schema the differences are returned
    (`TDRSchemaSetUpResult.table_differences`) for the caller to decide what to do.

    The whole schema is checked before anything is changed, so an invalid schema changes nothing.
    """

    def __init__(self, tdr: TDR, dataset_id: str, tdr_schema: Union[dict, list]):
        """
        Initialize the SetUpTDRTablesFromSchema class.

        **Args:**
        - tdr (`ops_utils.tdr_utils.tdr_api_utils.TDR`): An instance of the TDR class.
        - dataset_id (str): The ID of the dataset.
        - tdr_schema (Union[dict, list]): The schema, loaded from JSON. Any form
                `ops_utils.tdr_utils.tdr_schema_validation_utils.parse_tdr_schema` accepts: a TDR schema object
                (`{"tables": [...], "relationships": [...]}`), an object holding one under `schema`, or a list of
                tables.
        """
        self.tdr = tdr
        """@private"""
        self.dataset_id = dataset_id
        """@private"""
        self.tdr_schema = tdr_schema
        """@private"""

    def _get_dataset_schema(self) -> dict:
        return self.tdr.get_dataset_info(dataset_id=self.dataset_id, info_to_include=["SCHEMA"]).json()["schema"]

    @staticmethod
    def _relationship_problems(relationship: dict, columns_by_table: dict[str, set[str]]) -> list[str]:
        problems = []
        for end in ("from", "to"):
            table = relationship[end]["table"]
            column = relationship[end]["column"]
            if table not in columns_by_table:
                problems.append(
                    f"Relationship '{relationship['name']}' uses table '{table}', which is not in the provided "
                    "schema or the dataset"
                )
            elif column not in columns_by_table[table]:
                problems.append(
                    f"Relationship '{relationship['name']}' uses column '{column}', which is not in table '{table}'"
                )
        return problems

    def run(self) -> TDRSchemaSetUpResult:
        """
        Create the missing tables and relationships in the dataset.

        **Returns:**
        - TDRSchemaSetUpResult: What was done, and the dataset's tables afterwards.

        **Raises:**
        - TDRSchemaValidationError: If the provided schema is not valid. Nothing in the dataset is changed.
        """
        schema = parse_tdr_schema(self.tdr_schema)
        provided_tables = {table["name"]: table for table in schema["tables"]}

        dataset_schema = self._get_dataset_schema()
        existing_tables = {table["name"]: table for table in dataset_schema["tables"]}
        existing_relationships = {
            relationship["name"]: relationship for relationship in dataset_schema.get("relationships") or []
        }

        tables_to_create = [table for name, table in provided_tables.items() if name not in existing_tables]
        table_differences = {}
        for name, table in provided_tables.items():
            if name in existing_tables:
                differences = compare_table_schemas(expected_table=table, existing_table=existing_tables[name])
                if differences:
                    table_differences[name] = differences
                    logging.warning(
                        f"Table '{name}' is already in the dataset and does not match the provided schema. It will "
                        "not be changed. Differences:\n- " + "\n- ".join(differences)
                    )
                else:
                    logging.info(f"Table '{name}' is already in the dataset and matches the provided schema")

        # The columns each table will have once the missing tables are created
        columns_by_table = {
            name: {column["name"] for column in table["columns"]} for name, table in existing_tables.items()
        }
        columns_by_table.update(
            {table["name"]: {column["name"] for column in table["columns"]} for table in tables_to_create}
        )
        relationships_to_add = []
        problems = []
        for relationship in schema["relationships"]:
            existing = existing_relationships.get(relationship["name"])
            if existing is not None:
                if existing.get("from") != relationship["from"] or existing.get("to") != relationship["to"]:
                    logging.warning(
                        f"Relationship '{relationship['name']}' is already in the dataset but is defined differently "
                        "in the provided schema. It will not be changed"
                    )
                continue
            relationship_problems = self._relationship_problems(relationship, columns_by_table)
            if relationship_problems:
                problems.extend(relationship_problems)
            else:
                relationships_to_add.append(relationship)
        if problems:
            raise TDRSchemaValidationError(
                "The provided schema is not valid for this dataset. Nothing was changed:\n- " + "\n- ".join(problems)
            )

        if tables_to_create:
            names = [table["name"] for table in tables_to_create]
            logging.info(f"Creating {len(names)} table(s) from the provided schema: {', '.join(names)}")
            self.tdr.update_dataset_schema(
                dataset_id=self.dataset_id,
                update_note=f"Creating tables from provided schema in dataset {self.dataset_id}",
                tables_to_add=tables_to_create
            )
        else:
            logging.info("Every table in the provided schema is already in the dataset")
        # Added after the tables, since a relationship can only use tables that already exist
        if relationships_to_add:
            names = [relationship["name"] for relationship in relationships_to_add]
            logging.info(f"Adding {len(names)} relationship(s) from the provided schema: {', '.join(names)}")
            self.tdr.update_dataset_schema(
                dataset_id=self.dataset_id,
                update_note=f"Adding relationships from provided schema in dataset {self.dataset_id}",
                relationships_to_add=relationships_to_add
            )

        if tables_to_create or relationships_to_add:
            dataset_schema = self._get_dataset_schema()
        return TDRSchemaSetUpResult(
            provided_tables=provided_tables,
            dataset_tables={table["name"]: table for table in dataset_schema["tables"]},
            created_tables=[table["name"] for table in tables_to_create],
            added_relationships=[relationship["name"] for relationship in relationships_to_add],
            table_differences=table_differences,
        )
