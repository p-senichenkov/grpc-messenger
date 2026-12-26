from typing import ClassVar

from grpc_tools.command import BuildPackageProtos
from setuptools.command.build import build


class StrictProtos(BuildPackageProtos):
    def run(self):
        self.strict_mode = True
        super().run()


class Build(build):
    sub_commands: ClassVar = [("build_proto", None), *build.sub_commands]
