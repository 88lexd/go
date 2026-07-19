# Setup and Init of this Project/Workspace
Since I am writing multiple modules (not packages... I need to setup a workspace)

```shell
mkdir calculator
cd calculator
go mod init github.com/88lexd/go/learning-go-modules/calculator/v2

cd ..

mkdir person
go mod init github.com/88lexd/go/learning-go-modules/person/v2

cd ..

# At this root dir
go work init ./calculator/ ./person/


# Added this later... after init workspace... so i must add it manually
mkdir main
cd main
go mod init github.com/88lexd/go/learning-go-modules/main/v2

cd ..

# This adds the `main` module to to the `go.work` file
go work use ./main/
```

# Running the App
```shell
make run
```