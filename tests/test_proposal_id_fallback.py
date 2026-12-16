import h5py
import pytest

from scicat_dataset import _retrieve_values_from_file
from scicat_metadata import SampleAttachmentConfig, VariableConfigNexusFile


@pytest.fixture
def h5file_with_both_ids():
    with h5py.File("both.h5", "w", driver="core", backing_store=False) as f:
        f.create_dataset("/entry/proposal_identifier", data=["530878"])
        f.create_dataset("/entry/experiment_identifier", data=["530878-1"])
        yield f


@pytest.fixture
def h5file_with_old_id_only():
    with h5py.File("old.h5", "w", driver="core", backing_store=False) as f:
        f.create_dataset("/entry/experiment_identifier", data=["530878"])
        yield f


@pytest.fixture
def h5file_without_ids():
    with h5py.File("none.h5", "w", driver="core", backing_store=False) as f:
        f.create_group("/entry")
        yield f


def _proposal_id_variable() -> VariableConfigNexusFile:
    return VariableConfigNexusFile(
        source="NXS",
        value_type="string",
        path="/entry/proposal_identifier",
        fallback_path="/entry/experiment_identifier",
    )


def test_nexus_variable_reads_path_when_present(h5file_with_both_ids) -> None:
    value = _retrieve_values_from_file(_proposal_id_variable(), h5file_with_both_ids)
    assert value.value == "530878"


def test_nexus_variable_reads_fallback_path_when_path_missing(
    h5file_with_old_id_only,
) -> None:
    value = _retrieve_values_from_file(_proposal_id_variable(), h5file_with_old_id_only)
    assert value.value == "530878"


def test_nexus_variable_without_fallback_path_raises_when_path_missing(
    h5file_with_old_id_only,
) -> None:
    variable = VariableConfigNexusFile(
        source="NXS", value_type="string", path="/entry/proposal_identifier"
    )
    with pytest.raises(KeyError):
        _retrieve_values_from_file(variable, h5file_with_old_id_only)


def test_sample_attachment_reads_proposal_identifier(h5file_with_both_ids) -> None:
    proposal_id = SampleAttachmentConfig().read_proposal_id(file=h5file_with_both_ids)
    assert proposal_id == "530878"


def test_sample_attachment_falls_back_to_experiment_identifier(
    h5file_with_old_id_only,
) -> None:
    proposal_id = SampleAttachmentConfig().read_proposal_id(
        file=h5file_with_old_id_only
    )
    assert proposal_id == "530878"


def test_sample_attachment_returns_none_without_proposal_id(
    h5file_without_ids,
) -> None:
    assert SampleAttachmentConfig().read_proposal_id(file=h5file_without_ids) is None
