# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Read rows with list-like map keys into Pydantic models without losing entries.

Pydantic can make two keys of a map equal, such as ``(1, 2)`` and ``(2, 1)`` for a
frozenset, and then keeps only the last of their values.
"""

import dataclasses
import functools
import types
from collections import deque
from collections.abc import Mapping
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import pyarrow as pa
import pydantic
from pydantic_core import SchemaValidator

# The parts of a Pydantic schema that validate a value or what is in it. Map keys are
# left out, because they can't contain maps.
_INNER_SCHEMAS = (
    "schema",
    "items_schema",
    "values_schema",
    "extras_schema",
    "lax_schema",
    "strict_schema",
    "python_schema",
    "arguments_schema",
    "var_args_schema",
    "var_kwargs_schema",
    "steps",
    "fields",
    "definitions",
)

# Schemas that run code which can do anything with a value.
_FUNCTIONS = {
    "function-before",
    "function-after",
    "function-wrap",
    "function-plain",
    "call",
}

# Schemas that read a struct by the names of its fields.
_STRUCTS = {"model-fields", "typed-dict", "dataclass-args", "arguments"}

# Schemas that keep every map they get, hand it to an inner schema, or reject it.
_SAFE = {
    "any",
    "bool",
    "bytes",
    "callable",
    "chain",
    "complex",
    "custom-error",
    "dataclass",
    "date",
    "datetime",
    "decimal",
    "default",
    "definition-ref",
    "definitions",
    "deque",
    "float",
    "int",
    "is-instance",
    "is-subclass",
    "json-or-python",
    "lax-or-strict",
    "list",
    "literal",
    "model",
    "none",
    "nullable",
    "str",
    "time",
    "timedelta",
    "tuple",
    "url",
    "uuid",
}

_Handler = Callable[[Any], Any]


class _StandInType(type):
    """The type of classes that Pydantic uses in place of a model or dataclass.

    Pydantic can replace the schema of a class with the validator that the class has,
    which doesn't have the checks. It can't do that for a stand-in, which still
    creates instances of the class.
    """

    replaced: type
    reader: "MapModelReader"

    def __instancecheck__(cls, value: Any) -> bool:
        return isinstance(value, cls.replaced)

    def __call__(cls, /, **data: Any) -> Any:
        # Only for models with their own `__init__`.
        return cls.reader.call_init(cls.replaced, data)


def _new_instance(stand_in: _StandInType) -> Any:
    return stand_in.replaced.__new__(stand_in.replaced)


def _validator_as_schema(validator: SchemaValidator) -> Dict[str, Any]:
    """A schema that runs `validator`, if Pydantic reuses the validators of classes."""
    members = {"__pydantic_complete__": True, "__pydantic_validator__": validator}
    return {
        "type": "model",
        "cls": type("CheckedModel", (), members),
        "schema": {"type": "any"},
    }


@functools.lru_cache(maxsize=None)
def _reuses_validators() -> bool:
    """Whether Pydantic takes the validator of a nested model from its class, as it
    does since 2.11, instead of building it from the schema."""
    schema = _validator_as_schema(SchemaValidator({"type": "int"}))
    try:
        validator = SchemaValidator({"type": "nullable", "schema": schema})
        return validator.validate_python(1) == 1
    except Exception:
        return False


def _is_reused(schema: Mapping) -> bool:
    """Whether Pydantic takes the validator of this model from its class."""
    members = vars(schema["cls"])
    if (
        not _reuses_validators()
        or "generic_origin" in schema
        or members.get("__pydantic_complete__") is not True
        or not isinstance(members.get("__pydantic_validator__"), SchemaValidator)
    ):
        return False
    own = schema["cls"].__pydantic_core_schema__
    if own["type"] == "definitions":
        own = own["schema"]
    return own["type"] not in ("function-wrap", "function-after")


def _config(schema: Any) -> Any:
    """The configuration in the schema of a class."""
    definitions = {item["ref"]: item for item in schema.get("definitions", ())}
    while schema and schema["type"] not in ("model", "dataclass"):
        if schema["type"] == "definition-ref":
            schema = definitions[schema["schema_ref"]]
        else:  # a validator around the model, for example
            schema = schema.get("schema")
    return schema and schema.get("config")


def has_list_keys(arrow_type: pa.DataType) -> bool:
    """Whether `arrow_type` has a map that can have lists as keys at any depth."""
    if pa.types.is_map(arrow_type):
        key_type = arrow_type.key_type
        if pa.types.is_nested(key_type) or isinstance(
            key_type, (pa.BaseExtensionType, pa.DictionaryType)
        ):
            return True
    return any(
        has_list_keys(arrow_type.field(i).type) for i in range(arrow_type.num_fields)
    )


def has_collection_keys(value: Any) -> bool:
    """Whether `value` is a map with tuples or frozensets as keys."""
    return isinstance(value, Mapping) and any(
        isinstance(key, (tuple, frozenset)) for key in value
    )


def collection_maps(value: Any) -> List[Set[Any]]:
    """The keys of every map in `value` that has tuples or frozensets as keys."""
    found: List[Set[Any]] = []
    seen: Dict[int, Any] = {}

    def visit(item: Any) -> None:
        if item is None or isinstance(item, (float, int, str, bytes)):
            return  # vectors are long
        if id(item) in seen:
            return
        seen[id(item)] = item
        if isinstance(item, Mapping):
            if has_collection_keys(item):
                found.append(set(item))
            children = item.values()
        elif isinstance(item, (list, tuple, deque)):
            children = item
        elif isinstance(item, pydantic.BaseModel):
            extra = getattr(item, "__pydantic_extra__", None)
            children = [*vars(item).values(), extra]
        elif dataclasses.is_dataclass(item) and not isinstance(item, type):
            fields = dataclasses.fields(item)
            children = [getattr(item, field.name, None) for field in fields]
        else:
            return
        for child in children:
            visit(child)

    visit(value)
    return found


def _contains_maps(maps: List[Set[Any]], others: List[Set[Any]]) -> bool:
    """Whether `others` has a map of its own with all the keys, for each of `maps`."""
    rest = sorted(others, key=len)
    for keys in sorted(maps, key=len):
        for index, other in enumerate(rest):
            if keys <= other:
                del rest[index]
                break
        else:
            return False
    return True


# The maps that a function handed to Pydantic, and those that it got back.
_Call = Tuple[List[Set[Any]], List[Set[Any]]]


class MapModelReader:
    """Creates models from rows, and raises a ValueError if a map loses entries.

    The checks are put into the schema of the model, so they see the values that
    Pydantic really uses. Functions such as validators can do anything with a map.
    They have to leave its keys as they are, because a lost entry can't be told apart
    from one that was removed on purpose.
    """

    def __init__(self) -> None:
        self._validators: Dict[type, SchemaValidator] = {}
        self._building: List[type] = []
        self._problems: List[str] = []
        # The calls of the functions that are running, or None if they got no maps.
        self._calls: List[Optional[List[_Call]]] = []
        # The results and problems of the choices, for the unions that are running.
        self._choices: List[List[Tuple[Any, List[str]]]] = []

    def read(self, model: type, row: Dict[str, Any]) -> Any:
        """Do what `model(**row)` does, with the checks."""
        self._problems = []
        try:
            result = self._create(model, row)
        except pydantic.ValidationError:
            model(**row)  # raises the same error, but without the names of checks
            raise
        if self._problems:
            raise ValueError(self._problems[0])
        return result

    def call_init(self, model: type, data: Dict[str, Any]) -> Any:
        """Create a model with its own `__init__` inside of another one."""
        return self._record_call(data, functools.partial(self._create, model))

    def _lost(self) -> None:
        self._problems.append(
            "Cannot convert Arrow map with a duplicate map key to a dict"
        )

    def _unknown(self) -> None:
        self._problems.append(
            "Cannot check for a duplicate map key after validation. Read the map "
            "without validators that change it, or use to_arrow()"
        )

    def _create(self, model: type, data: Mapping) -> Any:
        validator = self._validator(model)

        def validate_python(value: Any, **options: Any) -> Any:
            validate = functools.partial(validator.validate_python, **options)
            return self._record_call(value, validate)

        def call(data: Mapping) -> Any:
            instance = model.__new__(model, **data)
            # `BaseModel.__init__` looks up the validator on the instance.
            checked = types.SimpleNamespace(validate_python=validate_python)
            members = {"__pydantic_validator__": checked}
            object.__setattr__(instance, "__dict__", members)
            instance.__init__(**data)
            vars(instance).pop("__pydantic_validator__", None)
            return instance

        return self._check_function(data, call)

    def _validator(self, model: type) -> SchemaValidator:
        """The validator of a class, with checks."""
        if model not in self._validators:
            schema = model.__pydantic_core_schema__
            self._building.append(model)
            checked = self._with_checks(schema)
            self._building.pop()
            # Pydantic doesn't reuse a validator that starts with a function.
            checked = {
                "type": "json-or-python",
                "json_schema": {"type": "any"},
                "python_schema": checked,
            }
            self._validators[model] = SchemaValidator(checked, _config(schema))
        return self._validators[model]

    def _with_checks(self, schema: Any) -> Any:
        """Copy a schema, or a part of one, and add the checks."""
        if isinstance(schema, (list, tuple)):
            return type(schema)(self._with_checks(item) for item in schema)
        if not isinstance(schema, Mapping):
            return schema
        kind = schema.get("type")
        if not isinstance(kind, str):  # such as the fields of a model by their names
            return {key: self._with_checks(item) for key, item in schema.items()}
        is_class = kind in ("model", "dataclass")
        if is_class and schema["cls"] not in self._building and _is_reused(schema):
            node = _validator_as_schema(self._validator(schema["cls"]))
            return {**node, "ref": schema["ref"]} if "ref" in schema else node

        inner = {k: self._with_checks(schema[k]) for k in _INNER_SCHEMAS if k in schema}
        node = {**schema, **inner}
        if is_class:
            node["cls"] = self._stand_in(schema["cls"])
        if kind in _FUNCTIONS or node.get("post_init") or node.get("custom_init"):
            for key in ("schema", "arguments_schema"):
                if key in node:
                    node[key] = self._wrap(node[key], self._record_call)
            return self._wrap(node, self._check_function)
        if kind.endswith("-field") or kind in _SAFE:
            return node
        if "keys_schema" in node or kind == "dict":
            return self._wrap(node, self._check_map)
        if kind in ("union", "tagged-union"):
            choices = node["choices"]
            if isinstance(choices, Mapping):
                node["choices"] = {k: self._choice(v) for k, v in choices.items()}
            else:
                node["choices"] = [self._choice(choice) for choice in choices]
            return self._wrap(node, self._check_union)
        if kind in _STRUCTS:
            return self._wrap(node, self._check_struct)
        return self._wrap(node, self._check_other)

    def _stand_in(self, replaced: type) -> type:
        members = {"__new__": _new_instance, "replaced": replaced, "reader": self}
        return _StandInType(replaced.__name__, (), members)

    def _wrap(self, schema: Dict[str, Any], check: Callable) -> Dict[str, Any]:
        function = {"type": "no-info", "function": check}
        wrapped = {"type": "function-wrap", "function": function, "schema": schema}
        if "ref" in schema:
            wrapped["ref"] = schema.pop("ref")
        return wrapped

    def _choice(self, choice: Any) -> Any:
        if isinstance(choice, tuple):
            return (self._choice(choice[0]), *choice[1:])
        if not isinstance(choice, dict):
            return choice  # another tag for one of the choices
        return self._wrap(self._with_checks(choice), self._record_choice)

    def _check_map(self, value: Any, handler: _Handler) -> Any:
        size = len(value) if has_collection_keys(value) else 0
        result = handler(value)
        if len(result) < size:
            self._lost()
        return result

    def _check_struct(self, value: Any, handler: _Handler) -> Any:
        is_map = has_collection_keys(value)
        result = handler(value)
        if is_map:
            self._unknown()
        return result

    def _check_other(self, value: Any, handler: _Handler) -> Any:
        maps = collection_maps(value)
        result = handler(value)
        if maps:
            self._unknown()
        return result

    def _check_function(self, value: Any, handler: _Handler) -> Any:
        maps = collection_maps(value)
        self._calls.append([] if maps else None)
        try:
            result = handler(value)
        finally:
            calls = self._calls.pop()
        self._check_calls(maps, calls or [], result)
        return result

    def _record_call(self, value: Any, handler: _Handler) -> Any:
        calls = self._calls[-1]
        problems = len(self._problems)
        before = collection_maps(value) if calls is not None else []
        try:
            result = handler(value)
        except BaseException:
            del self._problems[problems:]  # the function can go on without this call
            raise
        if calls is not None:
            calls.append((before, collection_maps(result)))
        return result

    def _check_calls(
        self, maps: List[Set[Any]], calls: List[_Call], result: Any
    ) -> None:
        """Check that a function gave its maps to Pydantic and returned the result."""
        if not maps:
            return
        after = collection_maps(result)
        if calls:
            kept = any(
                _contains_maps(maps, given) and _contains_maps(returned, after)
                for given, returned in calls
            )
        else:
            kept = _contains_maps(maps, after)
        if not kept:
            self._unknown()

    def _check_union(self, value: Any, handler: _Handler) -> Any:
        """Keep only the problems of the choice that Pydantic takes."""
        self._choices.append([])
        try:
            result = handler(value)
        finally:
            choices = self._choices.pop()
        taken = [problems for output, problems in choices if output is result]
        for problems in taken:
            self._problems.extend(problems)
        if not taken and collection_maps(value):
            self._unknown()
        return result

    def _record_choice(self, value: Any, handler: _Handler) -> Any:
        problems, self._problems = self._problems, []
        try:
            result = handler(value)
            self._choices[-1].append((result, self._problems))
        finally:
            self._problems = problems
        return result
