

def juice_executable(prefix_path, keys, temp_filename, additional_arguments = None):
    # juice worker for join will combine all lines within different files to the output file

    output = open(temp_filename, "w")

    # read and deal with each file
    for i in range(len(keys)):
        filename = prefix_path + str(keys[i]) + '.txt'
        each_key_file = open(filename, "r")

        file1_lines = []
        file2_lines = []

        for line in each_key_file:
            if line[0] == '1':
                file1_lines.append(line[2:-1])
            else:
                file2_lines.append(line[2:])

        # output each combination
        for v1 in file1_lines:
            for v2 in file2_lines:
                output.write(v1 + ',' +v2)

        each_key_file.close()

    output.close()

if __name__ == "__main__":
    prefix_path = "../MapleScripts/test_output_"
    keys = [41, 107, 109, 110, 111, 112, 113, 114, 115 ,117, 118]
    juice_executable(prefix_path,keys, "final_output.txt")


