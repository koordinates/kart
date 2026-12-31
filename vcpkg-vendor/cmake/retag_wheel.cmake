#
# Renames the wheel in WHEEL_DIR to use WHEEL_ID (eg: cp312-cp312-linux_x86_64), and updates its
# metadata to match. Maturin chooses its own tags, eg: cp312-abi3-linux_x86_64.
#
file(GLOB wheel "${WHEEL_DIR}/*.whl")
string(REPLACE "-" ";" tags "${WHEEL_ID}")
list(GET tags 0 python_tag)
list(GET tags 1 abi_tag)
list(GET tags 2 platform_tag)

execute_process(
  COMMAND ${PYTHON} -m wheel tags --remove --python-tag ${python_tag} --abi-tag ${abi_tag}
          --platform-tag ${platform_tag} ${wheel} COMMAND_ERROR_IS_FATAL ANY)
