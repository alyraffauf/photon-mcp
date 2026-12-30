_: {
  perSystem = {pythonTools, ...}: {
    treefmt.programs = {
      alejandra.enable = true;
      deadnix.enable = true;
      prettier.enable = true;
      ruff-check = {
        enable = true;
        package = pythonTools.ruff;
      };
      ruff-format = {
        enable = true;
        package = pythonTools.ruff;
      };
      shellcheck.enable = true;
      shfmt.enable = true;
      statix.enable = true;
    };
  };
}
