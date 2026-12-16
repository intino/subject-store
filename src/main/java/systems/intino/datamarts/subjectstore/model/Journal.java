package systems.intino.datamarts.subjectstore.model;

import systems.intino.datamarts.subjectstore.helpers.EscapeSymbol;
import systems.intino.datamarts.subjectstore.model.journals.FileJournal;
import systems.intino.datamarts.subjectstore.model.journals.StringJournal;
import systems.intino.datamarts.subjectstore.model.journals.StringJournalBuilder;

import java.io.File;
import java.io.IOException;
import java.util.List;

public interface Journal {
	boolean isEmpty();

	List<Transaction> transactions();

	static Journal from(File file) {
		return new FileJournal(file);
	}

	static Journal from(String value) {
		return new StringJournal(value);
	}

	static Builder from(Subject subject) {
		return new StringJournalBuilder(subject);
	}

	void add(Transaction transaction);

	interface Batch extends AutoCloseable {
		@Override
		void close() throws IOException;
	}

	interface Builder {
		Journal to(List<Term> terms);
	}

	record Transaction(Type type, String subject, String parameter) {
		public Transaction {
			parameter = escape(parameter);
		}

		@Override
		public String toString() {
			return type + " " + subject + " " + parameter;
		}

		private static String escape(String str) {
			return str.trim()
					.replace('\n', EscapeSymbol.NL)
					.replace('\t', EscapeSymbol.HT);
		}

		public static Transaction of(String line) {
			if(line.isBlank()) throw new BadTransactionException("Transaction line cannot be empty or blank");
			String[] split = line.split(" ", 3);
			if(split.length != 3) throw new BadTransactionException("Transaction must have 3 parts: type, subject and parameter, separated by 1 whitespace");
			return new Transaction(Type.valueOf(split[0]), split[1], split[2]);
		}


		public enum Type {
			put, set, del, drop, rename;

			@Override
			public String toString() {
				return this.name();
			}
		}

		public static class BadTransactionException extends RuntimeException {
			public BadTransactionException(String message) {
				super(message);
			}
		}
	}
}
