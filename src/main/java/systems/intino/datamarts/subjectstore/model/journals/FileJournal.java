package systems.intino.datamarts.subjectstore.model.journals;

import systems.intino.datamarts.subjectstore.model.Journal;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;

public class FileJournal implements Journal, Closeable {
	private final Path path;
	private OutputStream stream;
	private int activeBatches;
	private long generation;

	public FileJournal(File file) {
		this.path = file.toPath();
	}

	public List<Transaction> transactions() {
		return linesIn().stream()
				.filter(line -> !line.isBlank())
				.map(Transaction::of)
				.toList();
	}

	private List<String> linesIn() {
		try {
			return Files.readAllLines(path);
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
	}

	public synchronized Journal.Batch openJournalBatch() {
		activeBatches++;
		return new Journal.Batch() {
			private final long batchGeneration = generation;
			private boolean closed;

			@Override
			public void close() throws IOException {
				synchronized (FileJournal.this) {
					if (closed) return;
					closed = true;
					finishBatch(batchGeneration);
				}
			}
		};
	}

	private void finishBatch(long batchGeneration) throws IOException {
		if (batchGeneration != generation) return;
		if (--activeBatches == 0) closeStream();
	}

	@Override
	public synchronized void add(Transaction transaction) {
		try {
			write((transaction.toString() + "\n").getBytes());
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
	}

	private void write(byte[] bytes) throws IOException {
		if (activeBatches == 0) Files.write(path, bytes, CREATE, APPEND);
		else stream().write(bytes);
	}

	private OutputStream stream() throws IOException {
		if (stream == null) stream = openStream();
		return stream;
	}

	OutputStream openStream() throws IOException {
		return Files.newOutputStream(path, CREATE, APPEND);
	}

	public synchronized void closeStream() throws IOException {
		if (stream == null) return;
		OutputStream current = stream;
		stream = null;
		current.close();
	}

	@Override
	public synchronized void close() throws IOException {
		generation++;
		activeBatches = 0;
		closeStream();
	}

	public boolean isEmpty() {
		return !path.toFile().exists();
	}

}
