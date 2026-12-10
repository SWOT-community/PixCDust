#
# Copyright (C) 2024 Centre National d'Etudes Spatiales (CNES)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Virtual files: lazy references to remote SWOT products."""

import shutil
from abc import ABC, abstractmethod
from contextlib import closing
from pathlib import Path
from typing import IO


class VirtualFile(ABC):
    """Lazy reference to a remote file.

    Nothing is transferred until `open` or `download` is called.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """File name, used as local name by `download`."""

    @abstractmethod
    def open(self) -> IO[bytes]:
        """Open the remote file in binary read mode without downloading it.

        Some returned objects (earthaccess files) do not support the `with`
        statement: use `contextlib.closing(virtual_file.open())`.

        Returns:
            File-like object reading the remote content on demand.
        """

    def download(self, dest_dir: str | Path) -> Path:
        """Copy the remote file into dest_dir, unless it already exists.

        Args:
            dest_dir: Destination folder, created if missing.

        Returns:
            Path of the local file.
        """
        dest = Path(dest_dir) / self.name
        if not dest.exists():
            dest.parent.mkdir(parents=True, exist_ok=True)
            with closing(self.open()) as src, open(dest, "wb") as dst:
                shutil.copyfileobj(src, dst)
        return dest
