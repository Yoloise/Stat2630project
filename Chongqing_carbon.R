library(mongolite)
library(readr)

mongo_db_user <- "Yoloise"
mongo_db_password <- "Groupproject2630pw"
mongo_db_database <- "cityCarbon"
mongo_collection <- "ChongqingCarbon"
mongo_clustername <- "groupproject.ft5usfu.mongodb.net"

url_path <- sprintf(
  "mongodb+srv://%s:%s@%s/admin?retryWrites=true&w=majority",
  mongo_db_user, 
  mongo_db_password, 
  mongo_clustername
)

mongo_conn <- mongo(
  collection = mongo_collection, 
  db = mongo_db_database, 
  url = url_path, 
  verbose = TRUE
)

csv_file_path <- "D:/胡靖宜/作业/STAT/Stat2春/2630代码及数据/Chongqing Carbon Emission.csv"

df <- read_csv(
  csv_file_path, 
  show_col_types = FALSE,
  locale = locale(encoding = "GBK")
)

df <- as.data.frame(lapply(df, function(x) {
  if (is.character(x)) {
    iconv(x, from = "GBK", to = "UTF-8", sub = "")
  } else {
    x
  }
}))

insert_result <- mongo_conn$insert(df)

print("Connect message: ")
print(mongo_conn)
print("Insert result: ")
print(insert_result)
print(paste("Successfully inserted", nrow(df), "lines of data!"))