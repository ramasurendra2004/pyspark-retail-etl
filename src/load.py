def save_dataframe(
    df,
    path,
    file_format="parquet",
    mode="overwrite"
):
    if file_format == "parquet":
        df.write.mode(mode).parquet(path)

    elif file_format == "csv":
        df.write.mode(mode).option("header", True).csv(path)

    else:
        raise ValueError(
            f"Unsupported file format: {file_format}"
        )