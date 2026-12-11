# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import gc
import sys
import pytest
from unittest.mock import MagicMock

from core.architecture.managers.executor_manager import ExecutorManager
from core.models import State


# Sample operator code for testing
SAMPLE_OPERATOR_CODE = """
from pytexera import *

class TestOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
"""

SAMPLE_SOURCE_OPERATOR_CODE = """
from pytexera import *

class TestSourceOperator(UDFSourceOperator):
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        yield Tuple({"test": "data"})
"""

NON_ASCII_OPERATOR_CODE = """
from pytexera import *

class NonAsciiOperator(UDFOperatorV2):
    # コメント: user code may contain any Unicode text.
    GREETING = "café"

    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
"""

# Code the compiler generated for an operator inside a control block: two of
# its text properties refer to loop variable t and one to m, which it reads
# through loop_variable_text. It also decodes a plain text, and reads a name
# it computes, which no property refers to.
GENERATED_LOOKUPS_CODE = """
from pytexera import *

class ProcessTableOperator(UDFTableOperator):
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        name = "i"
        yield {
            "title": self.loop_variable_text('t'),
            "model": self.loop_variable_text('m'),
            "label": self.loop_variable_text('t'),
            "plain": self.decode_python_template('eA=='),
            "computed": self.loop_variable_text(name),
        }
"""

# Code generated where numeric and boolean properties refer to loop variables
# too: an integer property twice, a number one, and a text one.
GENERATED_VALUE_LOOKUPS_CODE = """
from pytexera import *

class ProcessTableOperator(UDFTableOperator):
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        yield {
            "x": self.loop_variable_value('n', 'integer'),
            "y": self.loop_variable_value('n', 'integer'),
            "opacity": self.loop_variable_value('alpha', 'number'),
            "title": self.loop_variable_text('t'),
        }
"""

# The same reads in a generated source operator, which binds before it produces.
GENERATED_SOURCE_LOOKUPS_CODE = """
from pytexera import *

class GenerateOperator(UDFSourceOperator):
    def produce(self) -> Iterator[Union[TupleLike, TableLike, None]]:
        yield {
            "model": self.loop_variable_text('m'),
            "title": self.loop_variable_text('t'),
        }
"""


class TestExecutorManager:
    """Test suite for ExecutorManager, focusing on R UDF plugin support."""

    @pytest.fixture
    def executor_manager(self):
        """Create a fresh ExecutorManager instance for each test."""
        manager = ExecutorManager()
        yield manager
        manager.close()

    def _mock_r_plugin(self, executor_class_name, is_source):
        """
        Helper to mock the texera_r plugin module.

        :param executor_class_name: Name of the executor class (e.g., 'RTupleExecutor')
        :param is_source: Whether the executor is a source operator
        :return: Tuple of (mock_texera_r, mock_executor_instance)
        """
        from core.models import SourceOperator, Operator

        mock_texera_r = MagicMock()
        mock_executor_class = MagicMock()
        setattr(mock_texera_r, executor_class_name, mock_executor_class)

        # Use appropriate spec based on operator type
        spec_class = SourceOperator if is_source else Operator
        mock_executor_instance = MagicMock(spec=spec_class)
        mock_executor_instance.is_source = is_source
        mock_executor_class.return_value = mock_executor_instance

        sys.modules["texera_r"] = mock_texera_r
        return mock_texera_r, mock_executor_instance

    def _cleanup_r_plugin(self):
        """Remove the mocked texera_r module from sys.modules."""
        if "texera_r" in sys.modules:
            del sys.modules["texera_r"]

    def test_initialization(self, executor_manager):
        """Test that ExecutorManager initializes correctly."""
        assert executor_manager.executor is None
        assert executor_manager.operator_module_name is None

    def test_reject_r_tuple_language(self, executor_manager, monkeypatch):
        """Test that 'r-tuple' language is rejected with ImportError when plugin is not available."""
        monkeypatch.setitem(sys.modules, "texera_r", None)
        with pytest.raises(ImportError) as exc_info:
            executor_manager.initialize_executor(
                code=SAMPLE_OPERATOR_CODE, is_source=False, language="r-tuple"
            )

        # Verify the error message mentions R operators require the texera-rudf package
        assert "texera-rudf" in str(exc_info.value) or "R operators require" in str(
            exc_info.value
        )

    def test_reject_r_table_language(self, executor_manager, monkeypatch):
        """Test that 'r-table' language is rejected with ImportError when plugin is not available."""
        monkeypatch.setitem(sys.modules, "texera_r", None)
        with pytest.raises(ImportError) as exc_info:
            executor_manager.initialize_executor(
                code=SAMPLE_OPERATOR_CODE, is_source=False, language="r-table"
            )

        # Verify the error message mentions R operators require the texera-rudf package
        assert "texera-rudf" in str(exc_info.value) or "R operators require" in str(
            exc_info.value
        )

    @pytest.mark.parametrize("language", ["r-tuple", "r-table"])
    def test_ui_parameters_reject_an_old_plugin(self, executor_manager, language):
        name = "RTupleExecutor" if language == "r-tuple" else "RTableExecutor"
        plugin, _ = self._mock_r_plugin(name, is_source=False)
        plugin.UI_PARAMETERS_API_VERSION = 0
        try:
            with pytest.raises(ImportError, match="texera-rudf >= 0.2.0"):
                executor_manager.initialize_executor(
                    "# Texera UI parameters: SDK v1\n...", False, language
                )
            getattr(plugin, name).assert_not_called()
        finally:
            self._cleanup_r_plugin()

    @pytest.mark.parametrize("language", ["r-tuple", "r-table"])
    def test_ui_parameters_accept_a_capable_plugin(self, executor_manager, language):
        name = "RTupleExecutor" if language == "r-tuple" else "RTableExecutor"
        plugin, executor = self._mock_r_plugin(name, is_source=False)
        plugin.UI_PARAMETERS_API_VERSION = 1
        try:
            executor_manager.initialize_executor(
                "# Texera UI parameters: SDK v1\n...", False, language
            )
            assert executor_manager.executor is executor
        finally:
            self._cleanup_r_plugin()

    def test_accept_r_tuple_language_with_plugin(self, executor_manager):
        """Test that 'r-tuple' language is accepted when plugin is available."""
        _, mock_executor = self._mock_r_plugin("RTupleExecutor", is_source=False)
        try:
            executor_manager.initialize_executor(
                code="# R code", is_source=False, language="r-tuple"
            )
            assert executor_manager.executor == mock_executor
        finally:
            self._cleanup_r_plugin()

    def test_accept_r_table_language_with_plugin(self, executor_manager):
        """Test that 'r-table' language is accepted when plugin is available."""
        _, mock_executor = self._mock_r_plugin("RTableExecutor", is_source=False)
        try:
            executor_manager.initialize_executor(
                code="# R code", is_source=False, language="r-table"
            )
            assert executor_manager.executor == mock_executor
        finally:
            self._cleanup_r_plugin()

    def test_accept_r_tuple_source_with_plugin(self, executor_manager):
        """Test that 'r-tuple' source operators work when plugin is available."""
        _, mock_executor = self._mock_r_plugin("RTupleSourceExecutor", is_source=True)
        try:
            executor_manager.initialize_executor(
                code="# R code", is_source=True, language="r-tuple"
            )
            assert executor_manager.executor == mock_executor
        finally:
            self._cleanup_r_plugin()

    def test_accept_r_table_source_with_plugin(self, executor_manager):
        """Test that 'r-table' source operators work when plugin is available."""
        _, mock_executor = self._mock_r_plugin("RTableSourceExecutor", is_source=True)
        try:
            executor_manager.initialize_executor(
                code="# R code", is_source=True, language="r-table"
            )
            assert executor_manager.executor == mock_executor
        finally:
            self._cleanup_r_plugin()

    def test_accept_python_language_regular_operator(self, executor_manager):
        """Test that 'python' language is accepted for regular operators."""
        # This should not raise any assertion error
        executor_manager.initialize_executor(
            code=SAMPLE_OPERATOR_CODE, is_source=False, language="python"
        )

        # Verify executor was initialized
        assert executor_manager.executor is not None
        # Module name comes from a process-wide counter, so it has the
        # right shape but its exact value depends on what other tests
        # have run in the same pytest session.
        assert executor_manager.operator_module_name is not None
        assert executor_manager.operator_module_name.startswith("udf-v")
        assert executor_manager.executor.is_source is False

    def test_accept_python_language_source_operator(self, executor_manager):
        """Test that 'python' language is accepted for source operators."""
        # This should not raise any assertion error
        executor_manager.initialize_executor(
            code=SAMPLE_SOURCE_OPERATOR_CODE, is_source=True, language="python"
        )

        # Verify executor was initialized
        assert executor_manager.executor is not None
        assert executor_manager.operator_module_name is not None
        assert executor_manager.operator_module_name.startswith("udf-v")
        assert executor_manager.executor.is_source is True

    def test_reject_other_unsupported_languages(self, executor_manager):
        """Test that other arbitrary languages still work (no R-specific check)."""
        # Languages other than r-tuple and r-table should be allowed to pass
        # the assertion, though they may fail at code execution
        try:
            executor_manager.initialize_executor(
                code=SAMPLE_OPERATOR_CODE,
                is_source=False,
                language="javascript",  # arbitrary language
            )
            # If we get here, the assertion passed (which is correct behavior)
            # But the code execution might fail, which is fine
        except AssertionError:
            # Should NOT raise AssertionError for non-R languages
            pytest.fail("Should not raise AssertionError for non-R languages")
        except Exception:
            # Other exceptions (like import errors) are expected and acceptable
            pass

    def test_gen_module_file_name_increments(self, executor_manager):
        """Test that module file names increment monotonically.

        The counter is process-wide so the absolute starting value
        depends on prior tests in the same pytest session; only the
        relative ordering matters for correctness.
        """
        module1, file1 = executor_manager.gen_module_file_name()
        module2, file2 = executor_manager.gen_module_file_name()
        module3, file3 = executor_manager.gen_module_file_name()

        def version(module_name: str) -> int:
            return int(module_name.removeprefix("udf-v"))

        v1 = version(module1)
        assert version(module2) == v1 + 1
        assert version(module3) == v1 + 2

        assert file1 == f"{module1}.py"
        assert file2 == f"{module2}.py"
        assert file3 == f"{module3}.py"

    def test_is_concrete_operator_static_method(self):
        """Test the is_concrete_operator static method."""
        from core.models import TupleOperatorV2

        # Should return True for concrete operator classes
        # Note: We can't easily test with actual concrete classes here without imports
        # This test just verifies the method exists and is callable
        assert hasattr(ExecutorManager, "is_concrete_operator")
        assert callable(ExecutorManager.is_concrete_operator)

        # Test with non-class
        assert ExecutorManager.is_concrete_operator("not a class") is False
        assert ExecutorManager.is_concrete_operator(123) is False

        # Test with abstract base classes (TupleOperatorV2 has abstract methods)
        assert ExecutorManager.is_concrete_operator(TupleOperatorV2) is False

    def test_regular_operator_is_not_source(self, executor_manager):
        """Test that regular operator with is_source=False works correctly."""
        executor_manager.initialize_executor(
            code=SAMPLE_OPERATOR_CODE, is_source=False, language="python"
        )
        assert executor_manager.executor.is_source is False

    def test_source_operator_mismatch_raises_error(self, executor_manager):
        """Test that mismatched source operator flag raises AssertionError."""
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.initialize_executor(
                code=SAMPLE_OPERATOR_CODE,
                is_source=True,  # Wrong: regular operator but marked as source
                language="python",
            )
        assert "SourceOperator API" in str(exc_info.value)

    def test_non_ascii_udf_source_round_trip(self, executor_manager):
        # importlib decodes the written source file as UTF-8 (PEP 3120), so
        # the write side must be pinned to UTF-8 as well; the locale default
        # (e.g. cp1252 on Windows, or LC_ALL=C) would break the write.
        executor_manager.initialize_executor(
            code=NON_ASCII_OPERATOR_CODE, is_source=False, language="python"
        )
        assert executor_manager.executor.GREETING == "café"

    @pytest.mark.parametrize("is_source", [False, True])
    def test_binding_requires_the_loop_variables_the_code_reads(
        self, executor_manager, is_source
    ):
        # The paper (sec. 5) reports a required value missing when the operator
        # binds its properties: the ones the compiler had its generated code
        # read through loop_variable_text, each once, in name order. A decoded
        # text and a name the code computes are no property's reference.
        code = GENERATED_SOURCE_LOOKUPS_CODE if is_source else GENERATED_LOOKUPS_CODE
        executor_manager.initialize_executor(
            code=code, is_source=is_source, language="python"
        )
        executor = executor_manager.executor
        executor.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as exc_info:
            executor.bind_loop_variables()
        assert str(exc_info.value) == "; ".join(
            f"the operator refers to loop variable ${name}, but no state message "
            "carried it before the operator's first tuple or the end of an input"
            for name in ("m", "t")
        )
        # Once both arrive, the binding takes them. A later message from a
        # more deeply nested loop leaves them as bound.
        executor.register_state(State({"t": "x", "m": "y"}), 1)
        executor.bind_loop_variables()
        executor.register_state(State({"t": "z"}), 0)
        assert executor.loop_variable_text("t") == "x"

    def test_binding_requires_the_loop_variable_values_the_code_reads(
        self, executor_manager
    ):
        # The numeric and boolean properties' references too: each once, by
        # name and kind, after the text ones. The last state comes from a more
        # deeply nested loop, so it replaces the value.
        executor_manager.initialize_executor(
            code=GENERATED_VALUE_LOOKUPS_CODE, is_source=False, language="python"
        )
        executor = executor_manager.executor
        executor.register_state(State({"i": 1}))
        with pytest.raises(RuntimeError) as exc_info:
            executor.bind_loop_variables()
        assert str(exc_info.value) == "; ".join(
            f"the operator refers to loop variable ${name}, but no state message "
            "carried it before the operator's first tuple or the end of an input"
            for name in ("t", "alpha", "n")
        )
        executor.register_state(State({"t": "x", "alpha": 0.5, "n": 3000000000}), 1)
        with pytest.raises(RuntimeError, match="does not fit its property"):
            executor.bind_loop_variables()
        executor.register_state(State({"n": 3}), 0)
        executor.bind_loop_variables()
        assert executor.loop_variable_value("n", "integer") == 3

    def test_another_value_of_a_loop_variable_the_code_reads_fails_after_binding(
        self, executor_manager
    ):
        # Xiaozhen's case on #9359: alpha = 0.25 before the first tuple, then
        # alpha = 0.75 from another branch of the same loop. As a JVM operator
        # does, the operator fails as the second message arrives and keeps the
        # bound value; another value of i, which its code does not read, is
        # no error.
        executor_manager.initialize_executor(
            code=GENERATED_VALUE_LOOKUPS_CODE, is_source=False, language="python"
        )
        executor = executor_manager.executor
        executor.register_state(State({"t": "x", "alpha": 0.25, "n": 3, "i": 1}))
        executor.bind_loop_variables()
        executor.register_state(State({"i": 2}))
        with pytest.raises(RuntimeError) as exc_info:
            executor.register_state(State({"alpha": 0.75}))
        assert str(exc_info.value) == (
            "loop variable alpha got two different values in one iteration, "
            "0.25 and 0.75: a loop's variables must not change inside its body"
        )
        assert executor.loop_variable_value("alpha", "number") == 0.25

    def test_tmp_dir_is_reclaimed_when_manager_is_abandoned(self):
        # `fs` reclaimed the tmp directory on GC (FS.__del__ -> TempFS.close()
        # -> clean()). A manager dropped without close() must still not leak,
        # so the TemporaryDirectory finalizer has to reproduce that.
        manager = ExecutorManager()
        root = manager.tmp_dir
        assert root.exists()
        sys.path.remove(str(root))
        del manager
        gc.collect()
        assert not root.exists()

    def test_close_when_sys_path_entry_already_removed(self):
        # Exercise the except ValueError branch: if the tmp directory has
        # already been pulled out of sys.path by something else, close()
        # should swallow the error and finish cleanly.
        manager = ExecutorManager()
        root = manager.tmp_dir
        sys.path.remove(str(root))
        manager.close()
        assert str(root) not in sys.path
        assert not root.exists()

    def test_close_when_tmp_dir_materialized_but_no_executor_loaded(self):
        # Exercise the branch where self.tmp_dir was touched (so the early
        # return is skipped) but operator_module_name is still None,
        # meaning the sys.modules.pop branch must NOT execute.
        manager = ExecutorManager()
        root = manager.tmp_dir
        assert manager.operator_module_name is None
        manager.close()
        assert str(root) not in sys.path
        assert not root.exists()

    def test_close_is_noop_when_tmp_dir_never_materialized(self):
        # The early return: no tmp directory was ever created, so close()
        # must not touch sys.path and must not raise.
        manager = ExecutorManager()
        before = list(sys.path)
        manager.close()
        assert sys.path == before
        assert "tmp_dir" not in manager.__dict__


# A reduced copy of the default Python UDF template (PythonUDFOpDescV2.
# defaultValue): the import is active and every class is commented out. The
# Scala specs check the real template text; this checks how it loads.
DEFAULT_TEMPLATE_CODE = """# Keep exactly ONE class below: uncomment it and delete the others.

from pytexera import *

# class ProcessTupleOperator(UDFOperatorV2):
#
#     @overrides
#     def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
#         yield tuple_
#
# class ProcessBatchOperator(UDFBatchOperator):
#     BATCH_SIZE = 10 # must be a positive integer
#
#     @overrides
#     def process_batch(self, batch: Batch, port: int) -> Iterator[Optional[BatchLike]]:
#         yield batch
#
# class ProcessTableOperator(UDFTableOperator):
#
#     @overrides
#     def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
#         yield table
"""


def uncomment_class(code: str, class_name: str) -> str:
    """Uncomment one `# class <name>` block of a template, as a user would."""
    lines, in_block = [], False
    for line in code.splitlines():
        if line.startswith("# class "):
            in_block = line.startswith(f"# class {class_name}")
        if in_block and line.startswith("#"):
            line = line[1:].removeprefix(" ")
        lines.append(line)
    return "\n".join(lines) + "\n"


class TestDefaultTemplate:
    @pytest.fixture
    def executor_manager(self):
        manager = ExecutorManager()
        yield manager
        manager.close()

    def test_untouched_template_reports_no_operator(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(DEFAULT_TEMPLATE_CODE)
        assert "one and only one Operator" in str(exc_info.value)

    @pytest.mark.parametrize(
        "class_name",
        ["ProcessTupleOperator", "ProcessBatchOperator", "ProcessTableOperator"],
    )
    def test_uncommenting_one_class_loads_without_adding_an_import(
        self, executor_manager, class_name
    ):
        code = uncomment_class(DEFAULT_TEMPLATE_CODE, class_name)
        executor = executor_manager.load_executor_definition(code)
        assert executor.__name__ == class_name


REPLACEMENT_OPERATOR_CODE = """
from pytexera import *

class ReplacementOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
"""

NO_OPERATOR_CODE = """
def helper():
    return 42
"""

TWO_OPERATORS_CODE = """
from pytexera import *

class FirstOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_

class SecondOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
"""


class TestUpdateExecutor:
    """Test suite for ExecutorManager.update_executor."""

    @pytest.fixture
    def initialized_manager(self):
        manager = ExecutorManager()
        manager.initialize_executor(
            code=SAMPLE_OPERATOR_CODE, is_source=False, language="python"
        )
        # Stamp custom attributes on the live instance so the dict-preservation
        # check works even if the underlying class came from a cached module.
        manager.executor.runtime_field = "set-after-init"
        manager.executor.counter = 6
        yield manager
        manager.close()

    def test_update_preserves_pre_update_dict_state(self, initialized_manager):
        before = initialized_manager.executor
        before_dict = dict(before.__dict__)

        initialized_manager.update_executor(
            code=REPLACEMENT_OPERATOR_CODE, is_source=False
        )

        # update_executor reuses the prior __dict__ on a freshly instantiated
        # operator — verify both halves: a NEW instance, but the OLD state.
        assert initialized_manager.executor is not before
        assert initialized_manager.executor.runtime_field == "set-after-init"
        assert initialized_manager.executor.counter == 6
        # Assert key presence explicitly so a missing key with an expected
        # value of None doesn't slip past via dict.get()'s default.
        after_dict = initialized_manager.executor.__dict__
        for key, value in before_dict.items():
            assert key in after_dict, f"key {key!r} missing after update"
            assert after_dict[key] == value

    def test_update_advances_module_name_monotonically(self, initialized_manager):
        # The module-name counter is process-wide, so absolute values
        # depend on prior tests in the same pytest session; only the
        # relative bump matters.
        before = initialized_manager.operator_module_name
        assert before is not None and before.startswith("udf-v")

        initialized_manager.update_executor(
            code=REPLACEMENT_OPERATOR_CODE, is_source=False
        )

        after = initialized_manager.operator_module_name
        assert after is not None and after.startswith("udf-v")
        assert int(after.removeprefix("udf-v")) == int(before.removeprefix("udf-v")) + 1

    def test_update_with_source_mismatch_raises_assertion(self, initialized_manager):
        # The replacement code is a regular operator, but is_source=True asks
        # the manager to treat it as a source operator. Same guardrail as
        # initialize_executor.
        with pytest.raises(AssertionError) as exc_info:
            initialized_manager.update_executor(
                code=REPLACEMENT_OPERATOR_CODE, is_source=True
            )
        assert "SourceOperator API" in str(exc_info.value)

    def test_update_with_no_operator_class_raises_assertion(self, initialized_manager):
        # load_executor_definition asserts exactly one Operator subclass exists
        # in the module — an empty module trips that assertion.
        with pytest.raises(AssertionError) as exc_info:
            initialized_manager.update_executor(code=NO_OPERATOR_CODE, is_source=False)
        assert "one and only one Operator" in str(exc_info.value)

    def test_update_with_multiple_operator_classes_raises_assertion(
        self, initialized_manager
    ):
        with pytest.raises(AssertionError) as exc_info:
            initialized_manager.update_executor(
                code=TWO_OPERATORS_CODE, is_source=False
            )
        assert "one and only one Operator" in str(exc_info.value)

    def test_repeated_updates_keep_carrying_the_running_state(
        self, initialized_manager
    ):
        # Update once, mutate the new instance, then update again — the second
        # update must see the *latest* state, not the snapshot from before
        # the first update.
        initialized_manager.update_executor(
            code=REPLACEMENT_OPERATOR_CODE, is_source=False
        )
        initialized_manager.executor.counter = 42
        initialized_manager.executor.added_after_update = True

        initialized_manager.update_executor(
            code=REPLACEMENT_OPERATOR_CODE, is_source=False
        )

        assert initialized_manager.executor.counter == 42
        assert initialized_manager.executor.added_after_update is True


WRONG_METHOD_CODE = """
from pytexera import *

class WrapperClass(UDFOperatorV2):
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        yield table
"""

MISSING_IMPORT_CODE = """
class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_, port):
        yield tuple_
"""

WRONG_METHOD_WITH_OVERRIDES_CODE = """
from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):
    @overrides
    def process_table(self, table: Table, port: int) -> Iterator[Optional[TableLike]]:
        yield table
"""

SYNTAX_ERROR_CODE = """from pytexera import *

class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int)
        yield tuple_
"""

RUNTIME_ERROR_AT_LOAD_CODE = """from pytexera import *

LOOKUP = {}["missing"]

class ProcessTupleOperator(UDFOperatorV2):
    def process_tuple(self, tuple_: Tuple, port: int) -> Iterator[Optional[TupleLike]]:
        yield tuple_
"""


def shown(error: BaseException) -> str:
    """The error text as the RPC server sends it: the message plus any notes."""
    return " ".join(
        part for part in (str(error), *getattr(error, "__notes__", ())) if part
    )


class TestActionableLoadErrors:
    """Load errors must name the cause and the fix for the UDF author."""

    @pytest.fixture
    def executor_manager(self):
        manager = ExecutorManager()
        yield manager
        manager.close()

    def test_no_class_says_to_keep_one_class(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(NO_OPERATOR_CODE)
        message = str(exc_info.value)
        assert "one and only one Operator" in message
        assert "No Operator class was found" in message

    def test_abstract_class_names_missing_method_and_matching_base(
        self, executor_manager
    ):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(WRONG_METHOD_CODE)
        message = str(exc_info.value)
        # One class that misses its method: the zero/two-classes sentence would mislead.
        assert "one and only one Operator" not in message
        assert "WrapperClass subclasses UDFOperatorV2" in message
        assert "does not implement process_tuple" in message
        assert "If you meant process_table, subclass UDFTableOperator" in message

    def test_two_classes_are_named(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(TWO_OPERATORS_CODE)
        message = str(exc_info.value)
        assert "one and only one Operator" in message
        assert "FirstOperator, SecondOperator" in message
        assert "Keep one" in message

    def test_missing_import_suggests_pytexera_import(self, executor_manager):
        with pytest.raises(NameError) as exc_info:
            executor_manager.load_executor_definition(MISSING_IMPORT_CODE)
        message = shown(exc_info.value)
        assert "name 'UDFOperatorV2' is not defined" in message
        assert "Add `from pytexera import *` at the top of the UDF" in message
        assert "line 2" in message

    def test_non_pytexera_name_error_has_no_import_hint(self, executor_manager):
        code = "from pytexera import *\n\nundefined_thing\n"
        with pytest.raises(NameError) as exc_info:
            executor_manager.load_executor_definition(code)
        message = shown(exc_info.value)
        assert "from pytexera import *" not in message
        assert "line 3" in message

    def test_overrides_mismatch_explains_method_pairing(self, executor_manager):
        with pytest.raises(TypeError) as exc_info:
            executor_manager.load_executor_definition(WRONG_METHOD_WITH_OVERRIDES_CODE)
        message = shown(exc_info.value)
        assert "No super class method found" in message
        assert "UDFTableOperator -> process_table" in message
        assert "remove @overrides" in message

    def test_syntax_error_reports_user_line(self, executor_manager):
        with pytest.raises(SyntaxError) as exc_info:
            executor_manager.load_executor_definition(SYNTAX_ERROR_CODE)
        assert exc_info.value.lineno == 4
        assert "line 4" in str(exc_info.value)

    def test_runtime_error_while_loading_reports_user_line(self, executor_manager):
        with pytest.raises(KeyError) as exc_info:
            executor_manager.load_executor_definition(RUNTIME_ERROR_AT_LOAD_CODE)
        # KeyError quotes its message, so the line is attached as a note.
        assert "line 3" in "".join(exc_info.value.__notes__)

    def test_error_without_user_line_or_hint_gets_no_note(self):
        error = ValueError("boom")
        ExecutorManager._add_user_code_hint(error, "/not/the/udf.py")
        assert not hasattr(error, "__notes__")

    def test_error_that_cannot_be_rebuilt_is_kept_as_is(self, executor_manager):
        # UnicodeDecodeError needs five constructor arguments, so the hint
        # can't be added by rebuilding it; the original error must survive.
        code = 'from pytexera import *\n\nb"\\xff".decode("utf-8")\n'
        with pytest.raises(UnicodeDecodeError) as exc_info:
            executor_manager.load_executor_definition(code)
        assert exc_info.value.object == b"\xff"


class TestLoadErrorHintEdgeCases:
    """Hints must not garble or misdescribe the user's original error."""

    @pytest.fixture
    def executor_manager(self):
        manager = ExecutorManager()
        yield manager
        manager.close()

    def test_key_error_message_is_not_wrapped_in_its_quotes(self, executor_manager):
        code = 'from pytexera import *\n\nLOOKUP = {}["missing"]\n'
        with pytest.raises(KeyError) as exc_info:
            executor_manager.load_executor_definition(code)
        assert exc_info.value.args == ("missing",)
        assert "line 3 of the UDF code" in "".join(exc_info.value.__notes__)

    def test_custom_exception_keeps_its_own_message(self, executor_manager):
        code = (
            "class CodeError(Exception):\n"
            "    def __init__(self, code):\n"
            "        self.code = code\n"
            "    def __str__(self):\n"
            "        return f'code={self.code}'\n"
            "\n"
            "raise CodeError(5)\n"
        )
        with pytest.raises(Exception) as exc_info:
            executor_manager.load_executor_definition(code)
        assert str(exc_info.value) == "code=5"
        assert exc_info.value.code == 5

    def test_name_error_keeps_its_name(self, executor_manager):
        with pytest.raises(NameError) as exc_info:
            executor_manager.load_executor_definition(MISSING_IMPORT_CODE)
        assert exc_info.value.name == "UDFOperatorV2"
        assert "Add `from pytexera import *`" in shown(exc_info.value)

    def test_empty_message_gets_no_leading_space(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition("assert False\n")
        assert str(exc_info.value) == ""
        assert shown(exc_info.value) == "(AssertionError at line 1 of the UDF code)"

    def test_unchanged_error_is_not_its_own_cause(self, executor_manager):
        code = 'from pytexera import *\n\nb"\\xff".decode("utf-8")\n'
        with pytest.raises(UnicodeDecodeError) as exc_info:
            executor_manager.load_executor_definition(code)
        assert exc_info.value.__cause__ is not exc_info.value

    def test_two_pytexera_bases_are_flagged(self, executor_manager):
        code = (
            "from pytexera import *\n\n"
            "class X(UDFOperatorV2, UDFTableOperator):\n"
            "    def process_tuple(self, tuple_, port):\n"
            "        yield tuple_\n"
        )
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(code)
        message = str(exc_info.value)
        assert "X uses more than one base class" in message
        assert "If you meant" not in message

    def test_non_udf_operator_gets_no_udf_pairing_list(self, executor_manager):
        code = "from pytexera import *\n\nclass MyLoop(LoopEndOperator):\n    pass\n"
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(code)
        message = str(exc_info.value)
        assert "MyLoop does not implement" in message
        assert "Each base class needs its own method" not in message

    def test_class_alias_is_not_counted_twice(self, executor_manager):
        code = (
            "from pytexera import *\n\n"
            "class X(UDFOperatorV2):\n"
            "    def process_tuple(self, tuple_, port):\n"
            "        yield tuple_\n\n"
            "Y = X\n"
        )
        assert executor_manager.load_executor_definition(code).__name__ == "X"

    def test_two_classes_message_does_not_forbid_helper_bases(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(TWO_OPERATORS_CODE)
        message = str(exc_info.value)
        assert "Keep one" in message
        assert "Helper classes must not subclass" not in message

    def test_no_class_message_says_import_at_the_top(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(NO_OPERATOR_CODE)
        assert "at the top" in str(exc_info.value)
        assert "as the first line" not in str(exc_info.value)


class TestLoadErrorReviewFollowUps:
    @pytest.fixture
    def executor_manager(self):
        manager = ExecutorManager()
        yield manager
        manager.close()

    def test_base_class_table_matches_the_pytexera_classes(self):
        import pytexera

        for base, method in ExecutorManager._BASE_CLASS_METHODS.items():
            assert getattr(pytexera, base).__abstractmethods__ == {method}

    def test_class_without_a_base_is_named_and_told_which_bases_to_use(
        self, executor_manager
    ):
        code = (
            "from pytexera import *\n\n"
            "class ProcessTupleOperator:\n"
            "    def process_tuple(self, tuple_, port):\n"
            "        yield tuple_\n"
        )
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(code)
        message = str(exc_info.value)
        assert "ProcessTupleOperator does not subclass a pytexera base class" in message
        assert "UDFOperatorV2" in message
        assert "one and only one Operator" not in message

    def test_no_class_in_a_source_udf_gives_a_source_example(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.load_executor_definition(NO_OPERATOR_CODE, is_source=True)
        message = str(exc_info.value)
        assert "class GenerateOperator(UDFSourceOperator):" in message
        assert "ProcessTupleOperator(UDFOperatorV2)" not in message

    def test_tuple_class_in_a_source_udf_says_what_to_subclass(self, executor_manager):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.initialize_executor(
                code=SAMPLE_OPERATOR_CODE, is_source=True, language="python"
            )
        message = str(exc_info.value)
        assert "SourceOperator API" in message
        assert "subclass UDFSourceOperator and implement produce()" in message

    def test_error_type_is_part_of_the_hint(self, executor_manager):
        with pytest.raises(NameError) as exc_info:
            executor_manager.load_executor_definition(MISSING_IMPORT_CODE)
        assert "(NameError at line 2 of the UDF code)" in shown(exc_info.value)

    def test_line_numbers_skip_the_injected_ui_parameter_hook(self, executor_manager):
        # The UI-parameter injector appends a hook method to the end of the first
        # class; the user's line 7 becomes line 10 in the code that is loaded.
        code = (
            "from pytexera import *\n"
            "\n"
            "class ProcessTupleOperator(UDFOperatorV2):\n"
            "    def process_tuple(self, tuple_, port):\n"
            "        yield tuple_\n"
            "\n"
            "    @overrides\n"
            "    def _texera_injected_ui_parameters(self) -> Dict[str, Any]:\n"
            '        return {"count": 1}\n'
            'VALUE = {}["k"]\n'
        )
        with pytest.raises(KeyError) as exc_info:
            executor_manager.load_executor_definition(code)
        assert "(KeyError at line 7 of the UDF code)" in shown(exc_info.value)

    def test_source_class_in_a_udf_with_input_says_what_to_subclass(
        self, executor_manager
    ):
        with pytest.raises(AssertionError) as exc_info:
            executor_manager.initialize_executor(
                code=SAMPLE_SOURCE_OPERATOR_CODE, is_source=False, language="python"
            )
        assert "cannot use UDFSourceOperator" in str(exc_info.value)

    @pytest.mark.parametrize(
        "loaded_line, decorated, expected",
        [
            (4, True, 4),  # before the hook: unchanged
            (10, True, 7),  # after a decorated hook (3 lines)
            (9, False, 7),  # after an undecorated hook (2 lines)
            (11, True, 8),  # a blank user line after the hook is not part of it
            (8, True, None),  # inside the hook: not a line the user wrote
        ],
    )
    def test_user_line_mapping(self, loaded_line, decorated, expected):
        hook = (["    @overrides"] if decorated else []) + [
            "    def _texera_injected_ui_parameters(self) -> Dict[str, Any]:",
            "        return {}",
        ]
        user = [
            "from pytexera import *",
            "",
            "class ProcessTupleOperator(UDFOperatorV2):",
            "    def process_tuple(self, tuple_, port):",
            "        yield tuple_",
            "",
        ]
        code = "\n".join(user + hook + ["", 'VALUE = {}["k"]']) + "\n"
        assert ExecutorManager._user_line(code, loaded_line) == expected

    def test_user_line_is_unchanged_without_a_hook(self):
        assert ExecutorManager._user_line("x = 1\ny = 2\n", 2) == 2


HOOK_LINES = (
    "    @overrides\n"
    "    def _texera_injected_ui_parameters(self) -> Dict[str, Any]:\n"
    '        return {"count": 1}\n'
)
CLASS_LINES = (
    "from pytexera import *\n"
    "\n"
    "class ProcessTupleOperator(UDFOperatorV2):\n"
    "    def process_tuple(self, tuple_, port):\n"
    "        yield tuple_\n"
    "\n"
)


class TestInjectedHookLineNumbers:
    @pytest.fixture
    def executor_manager(self):
        manager = ExecutorManager()
        yield manager
        manager.close()

    def test_syntax_error_after_the_hook_reports_the_user_line(self, executor_manager):
        # User line 7 is `x = (`; after injection it is line 10.
        with pytest.raises(SyntaxError) as exc_info:
            executor_manager.load_executor_definition(
                CLASS_LINES + HOOK_LINES + "x = (\n"
            )
        assert exc_info.value.lineno == 7

    def test_syntax_error_before_the_hook_is_unchanged(self, executor_manager):
        code = (
            "from pytexera import *\n"
            "\n"
            "class ProcessTupleOperator(UDFOperatorV2):\n"
            "    def process_tuple(self, tuple_, port)\n"
            "        yield tuple_\n"
            "\n" + HOOK_LINES
        )
        with pytest.raises(SyntaxError) as exc_info:
            executor_manager.load_executor_definition(code)
        assert exc_info.value.lineno == 4

    def test_error_inside_the_hook_is_not_given_a_user_line(self, executor_manager):
        # The hook only runs at load time if something calls it; force that so
        # the deepest frame in the UDF file is a generated line.
        hook = HOOK_LINES.replace('{"count": 1}', '{"count": 1 / 0}')
        code = (
            CLASS_LINES
            + hook
            + "ProcessTupleOperator()._texera_injected_ui_parameters()\n"
        )
        with pytest.raises(ZeroDivisionError) as exc_info:
            executor_manager.load_executor_definition(code)
        text = shown(exc_info.value)
        assert "(ZeroDivisionError in the generated UI-parameter code)" in text
        assert "at line" not in text

    def test_syntax_error_without_a_line_number_is_left_alone(self):
        error = SyntaxError("bad")
        ExecutorManager._correct_syntax_error_line(error, CLASS_LINES + HOOK_LINES)
        assert error.lineno is None

    def test_syntax_error_without_an_end_line_still_gets_its_line_corrected(self):
        error = SyntaxError("bad", ("udf.py", 10, 1, "x = (\n"))
        ExecutorManager._correct_syntax_error_line(
            error, CLASS_LINES + HOOK_LINES + "x = (\n"
        )
        assert (error.lineno, error.end_lineno) == (7, None)

    def test_syntax_error_spanning_the_hook_maps_each_end_separately(self):
        # Starts at user line 4 (before the hook), ends at loaded line 10 (after it).
        error = SyntaxError("bad", ("udf.py", 4, 1, "x\n", 10, 2))
        ExecutorManager._correct_syntax_error_line(
            error, CLASS_LINES + HOOK_LINES + "x = (\n"
        )
        assert (error.lineno, error.end_lineno) == (4, 7)

    def test_syntax_error_inside_the_hook_is_left_as_reported(self):
        error = SyntaxError("bad", ("udf.py", 8, 1, "x\n", 9, 2))
        ExecutorManager._correct_syntax_error_line(error, CLASS_LINES + HOOK_LINES)
        assert (error.lineno, error.end_lineno) == (8, 9)
