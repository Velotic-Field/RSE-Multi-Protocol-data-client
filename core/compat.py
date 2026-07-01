"""
core/compat.py
Compatibility patches for third-party libraries.
"""


def fix_asyncua_python314() -> None:
    """
    Fix asyncua 1.x compatibility with Python 3.14.

    Python 3.14 (PEP 649) defers annotation evaluation.  When annotations are
    resolved via typing.get_type_hints(), the class's own __dict__ is used as
    the local namespace.  In asyncua's generated uaprotocol_auto.py and
    uatypes.py, many dataclasses define a field typed as e.g.
    ``NodeId_: NodeId`` or ``StatusCode_: Optional[StatusCode]`` and then
    define a @property with the same name.  Python 3.14 evaluates the
    annotation lazily and finds the property descriptor instead of the class,
    causing issubclass()/isinstance() to raise TypeError.

    Two cases are fixed:
      1. Bare property annotation:   ``field: SomeClass`` → property object
      2. Union-wrapped property:     ``field: Optional[SomeClass]`` → prop | None

    Fix: iterate every class in both modules, detect property objects in
    annotations (directly or inside unions), and replace them with the correct
    type from the module globals.
    """
    import asyncua.ua.uaprotocol_auto as proto
    import asyncua.ua.uatypes as uatypes
    import asyncua.ua.ua_binary as ua_binary
    from typing import Union, get_origin, get_args

    def _fix_module(module) -> int:
        fixed = 0
        for cls_name in dir(module):
            cls = getattr(module, cls_name, None)
            if not isinstance(cls, type):
                continue
            try:
                ann = cls.__annotations__
            except AttributeError:
                continue

            for field_name, field_type in list(ann.items()):
                # Case 1: bare property (NodeId_: NodeId where NodeId is a property)
                if isinstance(field_type, property):
                    for attr_name in vars(cls):
                        if getattr(cls, attr_name, None) is field_type:
                            correct = getattr(module, attr_name, None)
                            if isinstance(correct, type):
                                ann[field_name] = correct
                                fixed += 1
                            break
                    continue

                # Case 2: union containing a property (Optional[StatusCode] where
                # StatusCode is a property → property_obj | None)
                if get_origin(field_type) != Union:
                    continue
                args = get_args(field_type)
                if not any(isinstance(a, property) for a in args):
                    continue
                new_args = []
                changed = False
                for arg in args:
                    if isinstance(arg, property):
                        for attr_name in vars(cls):
                            if getattr(cls, attr_name, None) is arg:
                                correct = getattr(module, attr_name, None)
                                if isinstance(correct, type):
                                    new_args.append(correct)
                                    changed = True
                                else:
                                    new_args.append(arg)
                                break
                        else:
                            new_args.append(arg)
                    else:
                        new_args.append(arg)
                if changed:
                    ann[field_name] = Union[tuple(new_args)]
                    fixed += 1

        return fixed

    total = _fix_module(proto) + _fix_module(uatypes)
    if total:
        ua_binary.create_dataclass_serializer.cache_clear()
        ua_binary._create_dataclass_deserializer.cache_clear()
        ua_binary._create_type_deserializer.cache_clear()
