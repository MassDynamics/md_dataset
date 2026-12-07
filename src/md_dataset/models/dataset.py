from __future__ import annotations
import abc
import re
import uuid
from enum import Enum
from typing import TYPE_CHECKING
from typing import Literal
import pandas as pd
from md_form.field_utils import MdDatasetBaseModel
from md_form.field_utils.conditional_validator import ConditionalRequiredMixin
from md_form.field_utils.field_helpers import select_field
from md_form.field_utils.rules_builder import is_required
from md_form.field_utils.when import When
from pydantic import Field
from pydantic import PrivateAttr
from pydantic import model_validator

if TYPE_CHECKING:
    from md_dataset.file_manager import FileManager


class DatasetType(Enum):
    INTENSITY = "INTENSITY"
    DOSE_RESPONSE = "DOSE_RESPONSE"
    DOSE_RESPONSE_AGGREGATE = "DOSE_RESPONSE_AGGREGATE"
    DOSE_RESPONSE_COMPARE = "DOSE_RESPONSE_COMPARE"
    PAIRWISE = "PAIRWISE"
    ANOVA = "ANOVA"
    ENRICHMENT = "ENRICHMENT"
    ORA = "ORA"
    WGCNA = "WGCNA"
    MOFA = "MOFA"
    TIME_COURSE = "TIME_COURSE"
    CAMERA_PR = "CAMERA_PR"
    MIXOMICS_DIABLO = "MIXOMICS_DIABLO"
    DIMENSIONALITY_REDUCTION = "DIMENSIONALITY_REDUCTION"
    CLUSTERING = "CLUSTERING"

class InputParams(ConditionalRequiredMixin, MdDatasetBaseModel):
  pass

class EntityInputParams(InputParams):
  entity_type: Literal[
      "Peptide",
      "Protein",
  ] = select_field(
      name="Entity Type",
      description="Entity type of the intensity dataset",
      default="Protein",
      rules=[is_required()],
      when=When.not_equals("input_datasets", None),
  )

class InputDatasetTable(MdDatasetBaseModel):
    name: str
    bucket: str = None
    key: str = None
    data: pd.DataFrame = None

    class Config:
        arbitrary_types_allowed = True

class InputDataset(MdDatasetBaseModel):
    id: uuid.UUID
    name: str
    job_run_params: dict = Field(default_factory=dict)
    type: DatasetType
    tables: list[InputDatasetTable]

    def populate_tables(self, file_manager: FileManager) -> InputDataset:
        tables = [
                InputDatasetTable(**table.dict(exclude={"data", "bucket", "key"}), \
                        data = file_manager.load_parquet_to_df( \
                            bucket = table.bucket, key = table.key)) \
                for table in self.tables]
        self.tables = tables

class IntensityEntity(str, Enum):
    PROTEIN = "Protein"
    PEPTIDE = "Peptide"
    GENE = "Gene"
    METABOLITE = "Metabolite"
    PTM = "PTM"
    PRECURSOR = "Precursor"

class IntensityTableType(Enum):
    INTENSITY = "intensity"
    METADATA = "metadata"
    RUNTIME_METADATA = "runtime_metadata"
    PTM_SITES = "ptm_sites"
    PTM_UNMAPPED = "ptm_unmapped"
    DIANN_STATS = "diann_stats"

class IntensityTable(MdDatasetBaseModel):
    type: IntensityTableType
    data: pd.DataFrame

    class Config:
        arbitrary_types_allowed = True

    @classmethod
    def table_name(cls, intensity_type: IntensityTableType, \
            entity_type: IntensityEntity = IntensityEntity.PROTEIN) -> str:
        return f"{entity_type.value}_{to_pascal(intensity_type.value)}"

class IntensityInputDataset(InputDataset):
    type: DatasetType = DatasetType.INTENSITY

    def table(self, table_type: IntensityTableType, \
            entity_type: IntensityEntity = IntensityEntity.PROTEIN) -> InputDatasetTable:
        return next(filter(lambda table: table.name == IntensityTable.table_name(table_type, entity_type), \
                self.tables), None)

class Dataset(MdDatasetBaseModel, abc.ABC):
    run_id: uuid.UUID
    dataset_type: DatasetType

    @abc.abstractmethod
    def tables(self) -> list:
        pass

    @abc.abstractmethod
    def dump(self) -> dict:
        pass

class IntensityData(MdDatasetBaseModel):
    entity: IntensityEntity
    tables: list[IntensityTable]

    class Config:
        arbitrary_types_allowed = True

class IntensityDataset(Dataset):
    intensity_tables: list[IntensityData]
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_intensity_tables(cls, values: dict) -> dict:
        intensity_tables = values.get("intensity_tables")
        if intensity_tables is None:
            msg = "IntensityData must have field 'intensity_tables' set, it must be set and cannot be None."
            raise ValueError(msg)

        if not isinstance(intensity_tables, list):
            msg = f"The field 'intensity_tables' must be a list, but got {type(intensity_tables).__name__}."
            raise TypeError(msg)

        required_table_types = {IntensityTableType.INTENSITY, IntensityTableType.METADATA}

        for i, datum in enumerate(intensity_tables):
            if not isinstance(datum, IntensityData):
                msg = f"Each item in 'intensity_tables' must be an IntensityData object, but got \
                        {type(datum).__name__} at index {i}."
                raise TypeError(msg)

            table_types = {table.type for table in datum.tables}
            missing_types = required_table_types - table_types

            if missing_types:
                for missing_type in sorted(missing_types, key=lambda x: x.value):
                    msg = f"The field '{missing_type.value}' must be set and cannot be None."
                    raise ValueError(msg)

            for table in datum.tables:
                if not isinstance(table.data, pd.DataFrame):
                    msg = f"Table data must be a pandas DataFrame, but got {type(table.data).__name__} \
                            for table type {table.type.value} at index {i}."
                    raise TypeError(msg)

        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        result = []
        for datum in self.intensity_tables:
            result.extend((self._path(datum.entity, table.type), table.data) for table in datum.tables)
        return result

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = []
            for datum in self.intensity_tables:
                result_tables.extend({
                    "id": str(uuid.uuid4()),
                    "name": "PTM_sites" if table.type == IntensityTableType.PTM_SITES
                            else "PTM_unmapped" if table.type == IntensityTableType.PTM_UNMAPPED
                            else "Diann_Stats" if table.type == IntensityTableType.DIANN_STATS
                            else f"{datum.entity.value}_{to_pascal(table.type.value)}",
                    "path": self._path(datum.entity, table.type),
                } for table in datum.tables)

            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, entity: IntensityEntity, data_type: IntensityTableType) -> str:
        if data_type == IntensityTableType.PTM_SITES:
            return f"job_runs/{self.run_id}/PTM_sites.parquet"
        if data_type == IntensityTableType.PTM_UNMAPPED:
            return f"job_runs/{self.run_id}/PTM_unmapped.parquet"
        if data_type == IntensityTableType.DIANN_STATS:
            return f"job_runs/{self.run_id}/Diann_Stats.parquet"
        return f"job_runs/{self.run_id}/{entity.value}_{to_pascal(data_type.value)}.parquet"

def to_pascal(s: str) -> str:
    if not s:
        return s
    parts = re.split(r"[_\W]+", s.strip())
    return "".join(p[:1].upper() + p[1:].lower() for p in parts if p)

class EnrichmentTableType(Enum):
    RESULTS = "results"
    RUNTIME_METADATA = "runtime_metadata"
    DATABASE_METADATA = "database_metadata"


class EnrichmentDataset(Dataset):
    """A enrichment dataset.

    Attributes:
    ----------
    results :  PandasDataFrame
        The dataframe containing the enrichment results
    runtime_metadata : PandasDataFrame
        Information about the dataset at runtime
    database_metadata : PandasDataFrame
        Information about the database used for the enrichment analysis
    """
    results: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    database_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["results"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        runtime_metadata = values.get("runtime_metadata")
        if runtime_metadata is not None and not isinstance(runtime_metadata, pd.DataFrame):
            msg = f"The field 'runtime_metadata' must be a pandas DataFrame if provided, but \
                    got {type(runtime_metadata).__name__}."
            raise TypeError(msg)

        database_metadata = values.get("database_metadata")
        if database_metadata is not None and not isinstance(database_metadata, pd.DataFrame):
            msg = f"The field 'database_metadata' must be a pandas DataFrame if provided, but \
                    got {type(database_metadata).__name__}."
            raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [(self._path(EnrichmentTableType.RESULTS), self.results)]
        if self.runtime_metadata is not None:
            tables.append((self._path(EnrichmentTableType.RUNTIME_METADATA), self.runtime_metadata))
        if self.database_metadata is not None:
            tables.append((self._path(EnrichmentTableType.DATABASE_METADATA), self.database_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = [
                {
                    "id": str(uuid.uuid4()),
                    "name": "output_comparisons",
                    "path": self._path(EnrichmentTableType.RESULTS),
                },
            ]
            if self.runtime_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "runtime_metadata",
                    "path": self._path(EnrichmentTableType.RUNTIME_METADATA),
                })
            if self.database_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "database_metadata",
                    "path": self._path(EnrichmentTableType.DATABASE_METADATA),
                })
            self._dump_cache = {
                    "type": self.dataset_type,
                    "run_id": self.run_id,
                    "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, table_type: EnrichmentTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"

class ORATableType(Enum):
    RESULTS = "results"
    RUNTIME_METADATA = "runtime_metadata"
    DATABASE_METADATA = "database_metadata"


class ORADataset(Dataset):
    """An ORA (Over-Representation Analysis) dataset.

    Attributes:
    ----------
    results : PandasDataFrame
        Per-pathway hypergeometric ORA results (Id, Name, Category,
        Entities in List, Entities in Pathway, Foreground, Background,
        GeneRatio, BgRatio, RichFactor, FoldEnrichment, ZScore, PValue,
        AdjPValue, OverlapGenes).
    runtime_metadata : PandasDataFrame
        Parameters used for the run (species, database, engine,
        background mode, interactor expansion, includeDisease, sizes,
        padjMethod, etc.).
    database_metadata : PandasDataFrame
        Gene-set collection metadata (annotation_id, annotation_name,
        annotation_description, items, size, linkout).
    """
    results: pd.DataFrame = None
    runtime_metadata: pd.DataFrame = None
    database_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        for optional in ("results", "runtime_metadata", "database_metadata"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = []
        if self.results is not None:
            tables.append((self._path(ORATableType.RESULTS), self.results))
        if self.runtime_metadata is not None:
            tables.append((self._path(ORATableType.RUNTIME_METADATA), self.runtime_metadata))
        if self.database_metadata is not None:
            tables.append((self._path(ORATableType.DATABASE_METADATA), self.database_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = []
            if self.results is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "ora_results",
                    "path": self._path(ORATableType.RESULTS),
                })
            if self.runtime_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "runtime_metadata",
                    "path": self._path(ORATableType.RUNTIME_METADATA),
                })
            if self.database_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "database_metadata",
                    "path": self._path(ORATableType.DATABASE_METADATA),
                })
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, table_type: ORATableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class PairwiseTableType(Enum):
    RESULTS = "results"
    RUNTIME_METADATA = "runtime_metadata"


class PairwiseDataset(Dataset):
    """A Pairwise dataset.

    Attributes:
    ----------
    results :  PandasDataFrame
        The dataframe containing the pairwise results
    runtime_metadata : PandasDataFrame
        Information about the dataset at runtime
    """
    results: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["results"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        runtime_metadata = values.get("runtime_metadata")
        if runtime_metadata is not None and not isinstance(runtime_metadata, pd.DataFrame):
            msg = f"The field 'runtime_metadata' must be a pandas DataFrame if provided, but \
                    got {type(runtime_metadata).__name__}."
            raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [(self._path(PairwiseTableType.RESULTS), self.results)]
        if self.runtime_metadata is not None:
            tables.append((self._path(PairwiseTableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache =  {
                    "type": self.dataset_type,
                    "run_id": self.run_id,
                    "tables": [
                        {
                            "id": str(uuid.uuid4()),
                            "name": "output_comparisons",
                            "path": self._path(PairwiseTableType.RESULTS),
                        },
                        {
                            "id": str(uuid.uuid4()),
                            "name": "runtime_metadata",
                            "path": self._path(PairwiseTableType.RUNTIME_METADATA),
                        },
                    ],
            }
        return self._dump_cache

    def _path(self, table_type: PairwiseTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class AnovaTableType(Enum):
    RESULTS = "results"
    RUNTIME_METADATA = "runtime_metadata"


class AnovaDataset(Dataset):
    """An ANOVA dataset.

    Attributes:
    -----------
    results : pd.DataFrame
        The dataframe containing the ANOVA analysis results.
    """
    results: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["results"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        runtime_metadata = values.get("runtime_metadata")
        if runtime_metadata is not None and not isinstance(runtime_metadata, pd.DataFrame):
            msg = f"The field 'runtime_metadata' must be a pandas DataFrame if provided, but \
                    got {type(runtime_metadata).__name__}."
            raise TypeError(msg)

        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [(self._path(AnovaTableType.RESULTS), self.results)]
        if self.runtime_metadata is not None:
            tables.append((self._path(AnovaTableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {
                        "id": str(uuid.uuid4()),
                        "name": "anova_results",
                        "path": self._path(AnovaTableType.RESULTS),
                    },
                    {
                        "id": str(uuid.uuid4()),
                        "name": "runtime_metadata",
                        "path": self._path(AnovaTableType.RUNTIME_METADATA),
                    },
                ],
            }
        return self._dump_cache

    def _path(self, table_type: AnovaTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class DoseResponseTableType(Enum):
    OUTPUT_CURVES = "output_curves"
    OUTPUT_VOLCANOES = "output_volcanoes"
    INPUT_DRC = "input_drc"
    RUNTIME_METADATA = "runtime_metadata"

class DoseResponseDataset(Dataset):
    """A dose-response dataset.

    Attributes:
    ----------
    output_curves :  PandasDataFrame
        The dataframe containing the dose-response results to create dose-response curves
    output_volcanoes : PandasDataFrame
        The dataframe containing the dose-response results to create dose-response volcano plots
    input_drc : PandasDataFrame
        The dataframe containing the dose-response input data
    runtime_metadata : PandasDataFrame
        Information about the dataset at runtime
    """
    output_curves: pd.DataFrame
    output_volcanoes: pd.DataFrame
    input_drc: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["output_curves", "output_volcanoes", "input_drc"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        runtime_metadata = values.get("runtime_metadata")
        if runtime_metadata is not None and not isinstance(runtime_metadata, pd.DataFrame):
            msg = f"The field 'runtime_metadata' must be a pandas DataFrame if provided, but \
                    got {type(runtime_metadata).__name__}."
            raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [
            (self._path(DoseResponseTableType.OUTPUT_CURVES), self.output_curves),
            (self._path(DoseResponseTableType.OUTPUT_VOLCANOES), self.output_volcanoes),
            (self._path(DoseResponseTableType.INPUT_DRC), self.input_drc),
        ]
        if self.runtime_metadata is not None:
            tables.append((self._path(DoseResponseTableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self, entity_type: str | None = None) -> dict: # noqa: ARG002
        if self._dump_cache is None:
            self._dump_cache =  {
                    "type": self.dataset_type,
                    "run_id": self.run_id,
                    "tables": [
                        {
                            "id": str(uuid.uuid4()),
                            "name": "output_curves",
                            "path": self._path(DoseResponseTableType.OUTPUT_CURVES),
                        },
                    {
                            "id": str(uuid.uuid4()),
                            "name": "output_volcanoes",
                            "path": self._path(DoseResponseTableType.OUTPUT_VOLCANOES),
                        },
                        {
                            "id": str(uuid.uuid4()),
                            "name": "input_drc",
                            "path": self._path(DoseResponseTableType.INPUT_DRC),
                        },
                        {
                            "id": str(uuid.uuid4()),
                            "name": "runtime_metadata",
                            "path": self._path(DoseResponseTableType.RUNTIME_METADATA),
                        },
                    ],
            }
        return self._dump_cache

    def _path(self, table_type: DoseResponseTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class DoseResponseCompareTableType(Enum):
    OUTPUT_COMPARISONS = "output_comparisons"
    OUTPUT_CURVES = "output_curves"
    INPUT_DRC = "input_drc"
    RUNTIME_METADATA = "runtime_metadata"


class DoseResponseCompareDataset(Dataset):
    """A dose-response curve-comparison dataset.

    A pairwise-style comparison of dose-response curves: every feature is
    compared treatment-vs-control across one or more comparisons. Mirrors the
    PAIRWISE convention (one ``output_comparisons`` row per feature, with each
    comparison's statistics in columns suffixed by the comparison label, e.g.
    ``MaxLog2FoldChange <treatment> - <control>``) while also carrying the
    fitted display curves so a curve-comparison viewer can plot both curves.

    Attributes:
    ----------
    output_comparisons : PandasDataFrame
        One row per feature; per-comparison statistics in suffixed columns
        (``MaxLog2FoldChange ...``, ``PValue ...``, ``AdjPValue ...``) plus the
        entity-metadata columns (``GroupId``, ``GroupLabel``, ``GroupLabelType``,
        ``GeneNames``, ``Description``, ``ProteinIds``).
    output_curves : PandasDataFrame
        Fitted control/compound curves over a dose grid (one row per
        feature x comparison x condition x grid point).
    input_drc : PandasDataFrame
        Per feature x sample input table (optional; for debugging / re-fitting).
    runtime_metadata : PandasDataFrame
        Information about the dataset at runtime (parameters, fit method).
    """
    output_comparisons: pd.DataFrame
    output_curves: pd.DataFrame
    input_drc: pd.DataFrame = None
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["output_comparisons", "output_curves"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        for optional in ("input_drc", "runtime_metadata"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [
            (self._path(DoseResponseCompareTableType.OUTPUT_COMPARISONS), self.output_comparisons),
            (self._path(DoseResponseCompareTableType.OUTPUT_CURVES), self.output_curves),
        ]
        if self.input_drc is not None:
            tables.append((self._path(DoseResponseCompareTableType.INPUT_DRC), self.input_drc))
        if self.runtime_metadata is not None:
            tables.append((self._path(DoseResponseCompareTableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = [
                {
                    "id": str(uuid.uuid4()),
                    "name": "output_comparisons",
                    "path": self._path(DoseResponseCompareTableType.OUTPUT_COMPARISONS),
                },
                {
                    "id": str(uuid.uuid4()),
                    "name": "output_curves",
                    "path": self._path(DoseResponseCompareTableType.OUTPUT_CURVES),
                },
            ]
            if self.input_drc is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "input_drc",
                    "path": self._path(DoseResponseCompareTableType.INPUT_DRC),
                })
            if self.runtime_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "runtime_metadata",
                    "path": self._path(DoseResponseCompareTableType.RUNTIME_METADATA),
                })
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, table_type: DoseResponseCompareTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class LegacyIntensityDataset(Dataset):
    """An intentisy dataset.

    Attributes:
    ----------
    intensity :  PandasDataFrame
        The dataframe containing intensity values
    metadata : PandasDataFrame
        Information about the dataset
    runtime_metadata : PandasDataFrame
        Information about the dataset at runtime
    """
    intensity: pd.DataFrame
    metadata: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["intensity", "metadata"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        runtime_metadata = values.get("runtime_metadata")
        if runtime_metadata is not None and not isinstance(runtime_metadata, pd.DataFrame):
            msg = f"The field 'runtime_metadata' must be a pandas DataFrame if provided, but \
                    got {type(runtime_metadata).__name__}."
            raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [(self._path(IntensityTableType.INTENSITY), self.intensity), \
                (self._path(IntensityTableType.METADATA), self.metadata)]
        if self.runtime_metadata is not None:
            tables.append((self._path(IntensityTableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache =  {
                    "type": self.dataset_type,
                    "run_id": self.run_id,
                    "tables": [
                        {
                            "id": str(uuid.uuid4()),
                            "name": "Protein_Intensity",
                            "path": self._path(IntensityTableType.INTENSITY),

                            },{
                                "id": str(uuid.uuid4()),
                                "name": "Protein_Metadata",
                                "path": self._path(IntensityTableType.METADATA),
                                },
                            ],
                    }
            if self.runtime_metadata is not None:
                self._dump_cache["tables"].append({
                    "id": str(uuid.uuid4()),
                    "name": "Protein_RuntimeMetadata",
                    "path": self._path(IntensityTableType.RUNTIME_METADATA),
                    })
        return self._dump_cache

    def _path(self, table_type: IntensityTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class WGCNATableType(Enum):
    MODULE_ASSIGNMENTS = "module_assignments"
    MODULE_EIGENENTITIES = "module_eigenentities"
    MODULE_TRAIT_CORRELATION = "module_trait_correlation"
    MODULE_MEMBERSHIP = "module_membership"
    SOFT_THRESHOLD = "soft_threshold"
    RUNTIME_METADATA = "runtime_metadata"


class WGCNADataset(Dataset):
    """A WGCNA (Weighted Gene Co-expression Network Analysis) dataset.

    Attributes:
    ----------
    module_assignments : PandasDataFrame
        Entity → module label mapping (`M0` = unassigned; real modules `M1, M2, ...`).
        First column is `entity`, holding the entity-type-specific label
        (`GeneNames` for gene runs, `ProteinIds` for protein runs,
        `ModifiedSequence` for peptide runs).
    module_eigenentities : PandasDataFrame
        Per-sample first-principal-component score for each module — the
        module-level summary expression vector across samples. Equivalent of
        WGCNA's "module eigengene" (PC1) generalised to any entity type.
    module_trait_correlation : PandasDataFrame
        Pearson r and p-value between each module eigengene and each trait
        (long format: module x trait). Empty if no trait was provided.
    soft_threshold : PandasDataFrame
        Full `pickSoftThreshold` sweep — R², slope, mean / median / max
        connectivity for each candidate soft-thresholding power.
    runtime_metadata : PandasDataFrame
        Package version, parameters used, selected β, module count.
    """
    module_assignments: pd.DataFrame
    module_eigenentities: pd.DataFrame
    module_membership: pd.DataFrame
    module_trait_correlation: pd.DataFrame = None
    soft_threshold: pd.DataFrame = None
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["module_assignments", "module_eigenentities", "module_membership"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        for optional in ("module_trait_correlation", "soft_threshold", "runtime_metadata"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [
            (self._path(WGCNATableType.MODULE_ASSIGNMENTS), self.module_assignments),
            (self._path(WGCNATableType.MODULE_EIGENENTITIES), self.module_eigenentities),
            (self._path(WGCNATableType.MODULE_MEMBERSHIP), self.module_membership),
        ]
        if self.module_trait_correlation is not None:
            tables.append(
                (self._path(WGCNATableType.MODULE_TRAIT_CORRELATION), self.module_trait_correlation),
            )
        if self.soft_threshold is not None:
            tables.append((self._path(WGCNATableType.SOFT_THRESHOLD), self.soft_threshold))
        if self.runtime_metadata is not None:
            tables.append((self._path(WGCNATableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = [
                {
                    "id": str(uuid.uuid4()),
                    "name": "module_assignments",
                    "path": self._path(WGCNATableType.MODULE_ASSIGNMENTS),
                },
                {
                    "id": str(uuid.uuid4()),
                    "name": "module_eigenentities",
                    "path": self._path(WGCNATableType.MODULE_EIGENENTITIES),
                },
                {
                    "id": str(uuid.uuid4()),
                    "name": "module_membership",
                    "path": self._path(WGCNATableType.MODULE_MEMBERSHIP),
                },
            ]
            if self.module_trait_correlation is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "module_trait_correlation",
                    "path": self._path(WGCNATableType.MODULE_TRAIT_CORRELATION),
                })
            if self.soft_threshold is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "soft_threshold",
                    "path": self._path(WGCNATableType.SOFT_THRESHOLD),
                })
            if self.runtime_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "runtime_metadata",
                    "path": self._path(WGCNATableType.RUNTIME_METADATA),
                })
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, table_type: WGCNATableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class MOFATableType(Enum):
    FACTOR_SCORES = "factor_scores"
    FACTOR_LOADINGS = "factor_loadings"
    VARIANCE_EXPLAINED = "variance_explained"
    FACTOR_METADATA_ASSOCIATION = "factor_metadata_association"
    RUNTIME_METADATA = "runtime_metadata"


class MOFADataset(Dataset):
    """A MOFA+ (Multi-Omics Factor Analysis) dataset.

    Attributes:
    ----------
    factor_scores : PandasDataFrame
        Per-sample coordinates in factor space.
        Long format: replicate, factor, score.
    factor_loadings : PandasDataFrame
        Weight of each feature on each factor within its view.
        Long format: view, GroupId, GroupLabel, factor, loading.
    variance_explained : PandasDataFrame
        Proportion of variance in each view explained by each factor.
        Long format: view, factor, variance_r2.
    factor_metadata_association : PandasDataFrame
        Post-hoc association of each factor with each selected sample-metadata
        column (which factor tracks which experimental variable). Optional —
        present only when the run was given sample metadata.
        Long format: factor, metadata_column, metadata_type, r2, p_value, test.
    runtime_metadata : PandasDataFrame
        Package version, parameters used, view names, sample count.
    """
    factor_scores: pd.DataFrame
    factor_loadings: pd.DataFrame
    variance_explained: pd.DataFrame
    factor_metadata_association: pd.DataFrame = None
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = ["factor_scores", "factor_loadings", "variance_explained"]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        for optional in ("factor_metadata_association", "runtime_metadata"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        tables = [
            (self._path(MOFATableType.FACTOR_SCORES), self.factor_scores),
            (self._path(MOFATableType.FACTOR_LOADINGS), self.factor_loadings),
            (self._path(MOFATableType.VARIANCE_EXPLAINED), self.variance_explained),
        ]
        if self.factor_metadata_association is not None:
            tables.append((self._path(MOFATableType.FACTOR_METADATA_ASSOCIATION), self.factor_metadata_association))
        if self.runtime_metadata is not None:
            tables.append((self._path(MOFATableType.RUNTIME_METADATA), self.runtime_metadata))
        return tables

    def dump(self) -> dict:
        if self._dump_cache is None:
            result_tables = [
                {
                    "id": str(uuid.uuid4()),
                    "name": "factor_scores",
                    "path": self._path(MOFATableType.FACTOR_SCORES),
                },
                {
                    "id": str(uuid.uuid4()),
                    "name": "factor_loadings",
                    "path": self._path(MOFATableType.FACTOR_LOADINGS),
                },
                {
                    "id": str(uuid.uuid4()),
                    "name": "variance_explained",
                    "path": self._path(MOFATableType.VARIANCE_EXPLAINED),
                },
            ]
            if self.factor_metadata_association is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "factor_metadata_association",
                    "path": self._path(MOFATableType.FACTOR_METADATA_ASSOCIATION),
                })
            if self.runtime_metadata is not None:
                result_tables.append({
                    "id": str(uuid.uuid4()),
                    "name": "runtime_metadata",
                    "path": self._path(MOFATableType.RUNTIME_METADATA),
                })
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": result_tables,
            }
        return self._dump_cache

    def _path(self, table_type: MOFATableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class TimeCourseTableType(Enum):
    STATS = "stats"
    CURVES = "curves"
    POINTS = "points"
    RUNTIME_METADATA = "runtime_metadata"


class TimeCourseDataset(Dataset):
    """A time-course dataset: moderated F-tests along a numeric sample variable, plus fitted profiles.

    The variable is continuous (time, temperature, dose, ...). The columns of stats and curves
    depend on the method, recorded in runtime_metadata.method: "spline" (moderated F-tests on a
    natural spline) or "nparc" (NPARC sigmoid melting curves for thermal profiling).

    Attributes:
    ----------
    stats : PandasDataFrame
        One row per entity and test, then entity metadata.
        spline: GroupId, test ("along_x", "trend_difference" or "curve_difference"), group,
        F, df1, df_residual, df_prior, AveExpr, P.Value, adj.P.Val, max_log2_change. df_residual is the same for
        every test of an entity; df_prior comes from the eBayes fit behind that test, so a
        per-group "along_x" test can carry its own value. df1 is per row, not per test: the
        rank of the tested coefficients, or NA when the entity's F is NA. max_log2_change is the
        volcano's effect size, read off the fitted curves: on along_x the curve's largest change
        from its value at the lowest x, on the tests between two groups the largest gap between
        their curves; NA with more than two groups. runtime_metadata.effect_convention says which
        group is subtracted.
        nparc: GroupId, test ("melting_curve" or "curve_difference"), group, F, df1, df2,
        P.Value, adj.P.Val, delta_Tm, rss_null, rss_alt, Tm, Tm_sd, Pl, a, b, AUMC, RSS, n_fitted,
        converged. The sigmoid columns are set on melting_curve rows and the test columns on
        curve_difference rows. delta_Tm, on curve_difference rows with two groups, is the Tm shift
        between them, as runtime_metadata.effect_convention says.
    curves : PandasDataFrame
        Fitted profiles on a grid over the covariate range, long format: GroupId, group, x, then
        fitted_log2 (spline) or fitted_fraction (nparc, the fraction of the lowest-temperature
        abundance). For spline, x is on the model scale of the covariate, log10 when
        log_transform_covariate is set, as recorded in runtime_metadata.curve_convention.
    points : PandasDataFrame, optional
        The samples the curves were fitted to, on the scale of curves, long format: GroupId,
        sample_name, group, x, then observed_log2 (spline) or observed_fraction (nparc), and
        imputed. Technical replicates are already averaged. Absent from runs before it was added.
    runtime_metadata : PandasDataFrame
        Package versions, the method, parameters used, design columns, knots.
    """
    stats: pd.DataFrame
    curves: pd.DataFrame
    points: pd.DataFrame = None
    runtime_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        for field_name in ("stats", "curves"):
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)
        for field_name in ("points", "runtime_metadata"):
            value = values.get(field_name)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = (
                    f"The field '{field_name}' must be a pandas DataFrame if provided, "
                    f"but got {type(value).__name__}."
                )
                raise TypeError(msg)
        return values

    def _table_types(self) -> list[TimeCourseTableType]:
        types = [TimeCourseTableType.STATS, TimeCourseTableType.CURVES]
        if self.points is not None:
            types.append(TimeCourseTableType.POINTS)
        if self.runtime_metadata is not None:
            types.append(TimeCourseTableType.RUNTIME_METADATA)
        return types

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        return [(self._path(t), getattr(self, t.value)) for t in self._table_types()]

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {"id": str(uuid.uuid4()), "name": t.value, "path": self._path(t)}
                    for t in self._table_types()
                ],
            }
        return self._dump_cache

    def _path(self, table_type: TimeCourseTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class CameraPRTableType(Enum):
    RESULTS = "results"
    RUNTIME_METADATA = "runtime_metadata"
    DATABASE_METADATA = "database_metadata"


class CameraPRDataset(Dataset):
    """A pre-ranked CAMERA (limma::cameraPR) enrichment dataset.

    Same tables as EnrichmentDataset: the results table is stored as results.parquet and
    exposed under the name "output_comparisons".

    Tests gene sets against a single per-entity statistic (e.g. MOFA factor loadings or a
    dose-response SpanData value) rather than against pairwise comparisons.

    Attributes:
    ----------
    results : PandasDataFrame
        Enrichment results per gene set, grouped by database.
    runtime_metadata : PandasDataFrame
        R and package versions, species, databases and enrichment method used.
    database_metadata : PandasDataFrame
        Gene set annotations (id, name, members, size) for each database.
    """
    results: pd.DataFrame
    runtime_metadata: pd.DataFrame = None
    database_metadata: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        value = values.get("results")
        if value is None:
            msg = "The field 'results' must be set and cannot be None."
            raise ValueError(msg)
        if not isinstance(value, pd.DataFrame):
            msg = f"The field 'results' must be a pandas DataFrame, but got {type(value).__name__}."
            raise TypeError(msg)
        for optional in ("runtime_metadata", "database_metadata"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = (
                    f"The field '{optional}' must be a pandas DataFrame if provided, "
                    f"but got {type(value).__name__}."
                )
                raise TypeError(msg)
        return values

    def _table_types(self) -> list[CameraPRTableType]:
        types = [CameraPRTableType.RESULTS]
        if self.runtime_metadata is not None:
            types.append(CameraPRTableType.RUNTIME_METADATA)
        if self.database_metadata is not None:
            types.append(CameraPRTableType.DATABASE_METADATA)
        return types

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        return [(self._path(t), getattr(self, t.value)) for t in self._table_types()]

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {"id": str(uuid.uuid4()), "name": self._table_name(t), "path": self._path(t)}
                    for t in self._table_types()
                ],
            }
        return self._dump_cache

    @staticmethod
    def _table_name(table_type: CameraPRTableType) -> str:
        # Same table names as EnrichmentDataset, so ENRICHMENT consumers work unchanged.
        if table_type is CameraPRTableType.RESULTS:
            return "output_comparisons"
        return table_type.value

    def _path(self, table_type: CameraPRTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class MixOmicsDiabloTableType(Enum):
    SAMPLE_SCORES = "sample_scores"
    COMPONENT_LOADINGS = "component_loadings"
    LOADINGS_CONTRIBUTION = "loadings_contribution"
    VARIANCE_EXPLAINED = "variance_explained"
    RUNTIME_METADATA = "runtime_metadata"
    TUNING_NCOMP = "tuning_ncomp"


class MixOmicsDiabloDataset(Dataset):
    """A mixOmics DIABLO (block.splsda) multi-omics dataset, produced by MDMixOmics.

    Long tables from which the mixOmics DIABLO plots can be recreated. Table names match the
    MDMixOmics runDiablo() output.

    Attributes:
    ----------
    sample_scores : PandasDataFrame
        Sample score per dataset and component, plus "weighted_average" rows across datasets.
        Long format: view, dataset_id, entity, replicate, component, score, group.
    component_loadings : PandasDataFrame
        Feature x component, for the features selected on at least one component: loading,
        correlation with its dataset's component, whether it was selected, and the training
        center and scale used for the feature. EntityId is the feature's identifier from the
        dataset metadata; entity_view_key is "<view>_component<k>" where the feature is selected
        on that component, empty otherwise.
        Long format: view, dataset_id, entity, GroupId, EntityId, component, entity_view_key,
        loading, correlation, selected, center, scale.
    loadings_contribution : PandasDataFrame
        Mean and median per outcome class of each selected feature, on the logged data and
        (mean_scaled, median_scaled) on the scaled data.
        Long format: view, dataset_id, entity, GroupId, EntityId, group, mean, median,
        mean_scaled, median_scaled.
    variance_explained : PandasDataFrame
        Per dataset and component: explained variance, variables kept, block weight, features.
        Long format: view, dataset_id, entity, component, explained_variance, keep_x,
        block_weight, n_features_input, n_features_used.
    runtime_metadata : PandasDataFrame
        One row: package versions, outcome, samples, subset and the model and tuning settings.
    tuning_ncomp : PandasDataFrame
        Optional, only when the number of components was tuned: cross-validated error rate by
        vote, distance, measure and component (the perf() output).
        Long format: vote, dist, measure, component, error_rate, error_rate_sd, chosen.
    """
    sample_scores: pd.DataFrame
    component_loadings: pd.DataFrame
    loadings_contribution: pd.DataFrame
    variance_explained: pd.DataFrame
    runtime_metadata: pd.DataFrame
    tuning_ncomp: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        required_fields = [
            "sample_scores", "component_loadings", "loadings_contribution", "variance_explained", "runtime_metadata",
        ]
        for field_name in required_fields:
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)
        value = values.get("tuning_ncomp")
        if value is not None and not isinstance(value, pd.DataFrame):
            msg = f"The field 'tuning_ncomp' must be a pandas DataFrame if provided, but got {type(value).__name__}."
            raise TypeError(msg)
        return values

    def _table_types(self) -> list[MixOmicsDiabloTableType]:
        types = [
            MixOmicsDiabloTableType.SAMPLE_SCORES,
            MixOmicsDiabloTableType.COMPONENT_LOADINGS,
            MixOmicsDiabloTableType.LOADINGS_CONTRIBUTION,
            MixOmicsDiabloTableType.VARIANCE_EXPLAINED,
            MixOmicsDiabloTableType.RUNTIME_METADATA,
        ]
        if self.tuning_ncomp is not None:
            types.append(MixOmicsDiabloTableType.TUNING_NCOMP)
        return types

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        return [(self._path(t), getattr(self, t.value)) for t in self._table_types()]

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {"id": str(uuid.uuid4()), "name": t.value, "path": self._path(t)}
                    for t in self._table_types()
                ],
            }
        return self._dump_cache

    def _path(self, table_type: MixOmicsDiabloTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class DimensionalityReductionTableType(Enum):
    SCORES = "scores"
    LOADINGS = "loadings"
    VARIANCE_EXPLAINED = "variance_explained"
    METADATA_ASSOCIATION = "metadata_association"
    QC = "qc"
    RUNTIME_METADATA = "runtime_metadata"


class DimensionalityReductionDataset(Dataset):
    """A dimensionality reduction dataset (PCA now; UMAP / t-SNE later).

    The same table names are used for every method and for both axes. Each run has one
    axis: "sample" (points are samples) or "feature" (points are entities). Rows carry an
    `axis` column; sample rows fill `replicate`, feature rows fill `GroupId` / `GroupLabel`.

    Attributes:
    ----------
    scores : PandasDataFrame
        Position of each point on each component. Required.
        Long format: axis, replicate, GroupId, GroupLabel, component, score.
    runtime_metadata : PandasDataFrame
        Method, axis, parameters, package version, filtering counts. Required.
        Long format: key, value.
    loadings : PandasDataFrame
        Weight of the other axis on each component. Optional — PCA only.
        Long format: axis, replicate, GroupId, GroupLabel, component, loading.
    variance_explained : PandasDataFrame
        Share of variance per component. Optional — PCA only.
        Long format: view, component, variance_r2, cumulative_r2, eigenvalue.
    metadata_association : PandasDataFrame
        Association of each component with each sample metadata column. Optional —
        sample axis only.
        Long format: component, metadata_column, metadata_type, r2, p_value, p_adj, test, n.
    qc : PandasDataFrame
        QC metrics per point. Optional — present when QC metrics are on.
        Long format: axis, replicate, GroupId, metric, value.
    """
    scores: pd.DataFrame
    runtime_metadata: pd.DataFrame
    loadings: pd.DataFrame = None
    variance_explained: pd.DataFrame = None
    metadata_association: pd.DataFrame = None
    qc: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        for field_name in ("scores", "runtime_metadata"):
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        for optional in ("loadings", "variance_explained", "metadata_association", "qc"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def _present(self) -> list[DimensionalityReductionTableType]:
        """Table types to persist, in a fixed order; optional ones only when supplied."""
        return [
            table_type for table_type in DimensionalityReductionTableType
            if getattr(self, table_type.value) is not None
        ]

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        return [(self._path(t), getattr(self, t.value)) for t in self._present()]

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {"id": str(uuid.uuid4()), "name": t.value, "path": self._path(t)}
                    for t in self._present()
                ],
            }
        return self._dump_cache

    def _path(self, table_type: DimensionalityReductionTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"


class ClusteringTableType(Enum):
    ASSIGNMENTS = "assignments"
    CLUSTER_SUMMARY = "cluster_summary"
    K_SELECTION = "k_selection"
    METADATA_ASSOCIATION = "metadata_association"
    SPATIAL_COHERENCE = "spatial_coherence"
    RUNTIME_METADATA = "runtime_metadata"


class ClusteringDataset(Dataset):
    """A clustering dataset (hierarchical, k-means, BANKSY spatial).

    The same table names are used for every method and for both axes. Each run has one
    axis: "sample" (points are samples) or "feature" (points are entities). Point rows carry an
    `axis` column; sample rows fill `replicate`, feature rows fill `GroupId` / `GroupLabel`.

    Attributes:
    ----------
    assignments : PandasDataFrame
        Cluster, silhouette and confidence per point. Required.
        Columns: axis, replicate, GroupId, GroupLabel, cluster, silhouette, confidence.
    cluster_summary : PandasDataFrame
        Size and mean quality per cluster. Required.
        Columns: cluster, n_items, mean_silhouette, mean_confidence, pct_items.
    k_selection : PandasDataFrame
        Mean silhouette for each number of clusters (or resolution) tried. Required.
        Columns: method, k, resolution, mean_silhouette, chosen.
    runtime_metadata : PandasDataFrame
        Method, axis, parameters, package version, filtering counts. Required.
        Long format: key, value.
    metadata_association : PandasDataFrame
        Clusters vs each chosen sample metadata column. Optional — sample axis only.
        Columns: metadata_column, metadata_type, n, n_levels, ARI, Cramers_V, Eta_Squared,
        p_value, technical, flag.
    spatial_coherence : PandasDataFrame
        Share of tissue neighbours in the same cluster, per cluster. Optional — when X/Y are given.
        Columns: cluster, n_items, spatial_coherence.
    """
    assignments: pd.DataFrame
    cluster_summary: pd.DataFrame
    k_selection: pd.DataFrame
    runtime_metadata: pd.DataFrame
    metadata_association: pd.DataFrame = None
    spatial_coherence: pd.DataFrame = None
    _dump_cache: dict = PrivateAttr(default=None)

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="before")
    def validate_dataframes(cls, values: dict) -> dict:
        for field_name in ("assignments", "cluster_summary", "k_selection", "runtime_metadata"):
            value = values.get(field_name)
            if value is None:
                msg = f"The field '{field_name}' must be set and cannot be None."
                raise ValueError(msg)
            if not isinstance(value, pd.DataFrame):
                msg = f"The field '{field_name}' must be a pandas DataFrame, but got {type(value).__name__}."
                raise TypeError(msg)

        for optional in ("metadata_association", "spatial_coherence"):
            value = values.get(optional)
            if value is not None and not isinstance(value, pd.DataFrame):
                msg = f"The field '{optional}' must be a pandas DataFrame if provided, but \
                        got {type(value).__name__}."
                raise TypeError(msg)
        return values

    def _present(self) -> list[ClusteringTableType]:
        """Table types to persist, in a fixed order; optional ones only when supplied."""
        return [
            table_type for table_type in ClusteringTableType
            if getattr(self, table_type.value) is not None
        ]

    def tables(self) -> list[tuple[str, pd.DataFrame]]:
        return [(self._path(t), getattr(self, t.value)) for t in self._present()]

    def dump(self) -> dict:
        if self._dump_cache is None:
            self._dump_cache = {
                "type": self.dataset_type,
                "run_id": self.run_id,
                "tables": [
                    {"id": str(uuid.uuid4()), "name": t.value, "path": self._path(t)}
                    for t in self._present()
                ],
            }
        return self._dump_cache

    def _path(self, table_type: ClusteringTableType) -> str:
        return f"job_runs/{self.run_id}/{table_type.value}.parquet"
