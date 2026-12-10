from dataclasses import dataclass

@dataclass(frozen=True)
class Stamp:
    size: int
    mtime_ns: int

    def key(self):
        return (self.size, self.mtime_ns)

class ChangedDuringRead(RuntimeError):
    pass

class ScopeError(ValueError):
    pass
