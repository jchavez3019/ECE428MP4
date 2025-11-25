import subprocess


def juice_executable(prefix_path, keys, temp_filename, additional_arguments = None):
    # there will be only one juice worker , and it will combine all the intermediate
    # file (just one with the key 1) together

    # output = open(temp_filename, "w")

    # sort the intermediate file
    cmd = 'sort ' + prefix_path + keys[0] + '.txt > ' + temp_filename
    subprocess.run(cmd, shell=True)

