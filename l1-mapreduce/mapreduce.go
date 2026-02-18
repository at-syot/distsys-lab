package main

import (
	"bufio"
	"fmt"
	"os"
)

type MapReduce struct {
	nMap    int
	nReduce int
	file    string
	master  string
}

func MakeMapReduce(nMap int, nReduce int,
	file string, master string,
) *MapReduce {
	m := &MapReduce{
		nMap:    nMap,
		nReduce: nReduce,
		file:    file,
		master:  master,
	}
	return m
}

func (m *MapReduce) Split() error {
	f, err := os.Open(m.file)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	nchunk := fi.Size() / int64(m.nMap)

	bWritten := 0
	nLine := 0
	nFile := 0

	// first splited file
	outf, err := os.Create(m.mapSplitFileName(m.file, nFile))
	if err != nil {
		return err
	}

	outfWriter := bufio.NewWriter(outf)
	scanner := bufio.NewScanner(f)
	defer func() {
		outfWriter.Flush()
		outf.Close()
	}()

	for scanner.Scan() {
		read := scanner.Text() + "\n"
		if bWritten > (int(nchunk) + len([]byte(read))) {
			bWritten = 0
			nFile += 1

			outfWriter.Flush()
			outf.Close()

			outf, _ = os.Create(m.mapSplitFileName(m.file, nFile))
			outfWriter = bufio.NewWriter(outf)

		}

		nn, err := outfWriter.WriteString(read)
		if err != nil {
			return fmt.Errorf("write err at line: {%d}, err: %w", nLine, err)
		}

		bWritten += nn
		nLine += 1
	}

	return nil
}

func (m *MapReduce) mapSplitFileName(file string, i int) string {
	return fmt.Sprintf("split-%s-%d.txt", file, i)
}

func (m *MapReduce) Run() {}
