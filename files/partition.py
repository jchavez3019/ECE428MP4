
num_lines = sum(1 for _ in open('weather.csv'))

# print(num_lines)
x = 1
for x in range(1,5):
    total_lines = num_lines*x/5
    file = open("weather.csv", "r")
    output_path = "weather_" + str(x) + "_5.csv"
    outputfile = open(output_path, "w")
    count = 0
    for line in file:
        if count >= total_lines:
            break
        outputfile.write(line)
        count += 1

    file.close()
    outputfile.close()